//! A small framework that implements the core loop of an MCP server.
//!
//! Dispatch happens on two levels:
//!
//! 1. Protocol level: JSON-RPC methods like `initialize`, `ping`,
//!    `tools/list` or `resources/read`. Most are implemented by the server
//!    itself. Any of them can be implemented (or overridden) by adding a public
//!    function to the `Handler` whose name is the method name, e.g.
//!    `pub fn @"resources/read"(...)`. See `types.client_requests` and
//!    `types.client_notifications` for the available methods.
//! 2. Primitive level: tools and prompts are registered at comptime in the
//!    server config. `tools/list` and `prompts/list` are generated from the
//!    config (including JSON Schemas) and `tools/call`/`prompts/get` are routed
//!    to the matching function based on `params.name`.
//!
//! Handler functions declare which arguments they want by type. Each
//! parameter may be one of:
//!
//! - `Handler`, `*Handler` or `*const Handler`: the handler
//! - `std.mem.Allocator`: an arena that is freed after the message has been handled
//! - `*mcp.Context`: request context for sending progress, log messages and notifications
//! - any other type: the parsed params (protocol level) or arguments (tools/prompts)
//!
//! Also see `examples/stdio_server.zig`.

const std = @import("std");
const json_rpc = @import("json_rpc.zig");
const types = @import("types.zig");
const schema = @import("schema.zig");
const Transport = @import("Transport.zig");
const Connection = @import("Connection.zig");

/// Problems a client can cause are never logged at `err` level: client input
/// must not be able to make the server look broken (and `err` logs fail tests).
const log = std.log.scoped(.mcp);

const stringify_options: std.json.Stringify.Options = .{ .emit_null_optional_fields = false };

/// Zig errors that are translated into specific JSON-RPC error codes when
/// returned by a protocol level handler function. Any other error is reported
/// as an `internal_error`.
pub const Error = error{
    ParseError,
    InvalidRequest,
    MethodNotFound,
    InvalidParams,
    InternalError,
    ResourceNotFound,
};

fn errorCode(err: anyerror) json_rpc.JsonRPCMessage.Response.Error.Code {
    return switch (err) {
        error.ParseError => .parse_error,
        error.InvalidRequest => .invalid_request,
        error.MethodNotFound => .method_not_found,
        error.InvalidParams => .invalid_params,
        error.ResourceNotFound => .resource_not_found,
        else => .internal_error,
    };
}

/// Passed to handler functions that request a `*Context` parameter.
pub const Context = struct {
    io: std.Io,
    /// Freed after the current message has been handled.
    arena: std.mem.Allocator,
    transport: *Transport,
    connection: *Connection,
    /// `null` when handling a notification.
    request_id: ?json_rpc.ID,
    /// Set if the client requested progress notifications for this request.
    progress_token: ?types.ProgressToken,
    /// Set when the request is handled concurrently (in its own task, while
    /// the server keeps reading messages) and can be canceled.
    in_flight: ?*Connection.InFlight = null,
    /// Set by `fail`. Replaces the error name in the reported message if the
    /// handler returns `error_message_for`.
    error_message: ?[]const u8 = null,
    error_message_for: ?anyerror = null,
    /// Set when `request` fails with `error.RequestFailed`: the error the
    /// client responded with.
    response_error: ?json_rpc.JsonRPCMessage.Response.Error = null,

    pub const SendError = Transport.WriteError || std.mem.Allocator.Error || JsonValueError;

    pub fn sendNotification(ctx: *Context, method: []const u8, comptime Params: type, params: Params) SendError!void {
        try checkJson(params);
        try ctx.transport.writeNotification(ctx.io, ctx.arena, method, Params, params, stringify_options);
    }

    /// Sends a `notifications/progress` notification. Does nothing if the
    /// client did not request progress notifications.
    pub fn sendProgress(ctx: *Context, progress: f64, total: ?f64, message: ?[]const u8) SendError!void {
        const token = ctx.progress_token orelse return;
        try ctx.sendNotification("notifications/progress", types.ProgressNotificationParams, .{
            .progressToken = token,
            .progress = progress,
            .total = total,
            .message = message,
        });
    }

    /// Sends a `notifications/message` notification if `level` is at least the
    /// level requested by the client. `data` may be any JSON serializable value.
    pub fn log(ctx: *Context, level: types.LoggingLevel, logger: ?[]const u8, data: anytype) SendError!void {
        if (ctx.connection.logLevel()) |min_level| {
            if (@backingInt(level) < @backingInt(min_level)) return;
        }
        const Params = struct {
            level: types.LoggingLevel,
            logger: ?[]const u8,
            data: @TypeOf(data),
        };
        try ctx.sendNotification("notifications/message", Params, .{ .level = level, .logger = logger, .data = data });
    }

    /// Like `log` with a formatted string as `data`.
    pub fn logf(ctx: *Context, level: types.LoggingLevel, comptime fmt: []const u8, args: anytype) SendError!void {
        try ctx.log(level, null, try std.fmt.allocPrint(ctx.arena, fmt, args));
    }

    /// Whether the client canceled the request (`notifications/cancelled`).
    /// The handler also receives `error.Canceled` from its next `Io` call.
    pub fn isCanceled(ctx: *const Context) bool {
        const in_flight = ctx.in_flight orelse return false;
        return in_flight.canceled.load(.acquire);
    }

    pub const RequestError = SendError || error{
        /// Requests to the client need `.concurrency = .concurrent`: the
        /// server must keep reading messages while the handler waits.
        RequestsUnavailable,
        /// The client did not declare the capability the method needs.
        CapabilityMissing,
        /// The client went away before responding.
        ConnectionClosed,
        /// The client responded with an error, see `response_error`.
        RequestFailed,
        /// The response does not match the method's result type.
        InvalidResponse,
        Canceled,
    };

    /// Sends a request to the client (see `types.server_requests`) and waits
    /// for its response, e.g.
    /// `try ctx.request("sampling/createMessage", .{ .messages = ..., .maxTokens = 100 })`.
    ///
    /// If the handler is canceled while waiting, the client is sent
    /// `notifications/cancelled` for the request and `error.Canceled` is
    /// returned.
    pub fn request(
        ctx: *Context,
        comptime method: []const u8,
        params: @field(types.server_requests, method).Params,
    ) RequestError!@field(types.server_requests, method).Result {
        const M = @field(types.server_requests, method);
        const connection = ctx.connection;
        // The response is read by the task that reads all messages; waiting
        // for it on that task would deadlock.
        if (ctx.in_flight == null) return error.RequestsUnavailable;
        ctx.response_error = null;

        const capabilities = connection.client_capabilities;
        const supported = if (comptime std.mem.eql(u8, method, "sampling/createMessage"))
            capabilities.sampling
        else if (comptime std.mem.eql(u8, method, "elicitation/create"))
            capabilities.elicitation
        else if (comptime std.mem.eql(u8, method, "roots/list"))
            capabilities.roots
        else
            true;
        if (!supported) return error.CapabilityMissing;
        if (M.Params != void) try checkJson(params);

        var pending: Connection.Pending = .{};
        const number = try connection.addPending(ctx.io, &pending);
        defer {
            // Remove first, so that no response can be delivered after it was freed.
            connection.removePending(ctx.io, number);
            if (pending.response) |response| connection.gpa.free(response);
        }
        var id_buffer: [Connection.request_id_prefix.len + 20]u8 = undefined;
        const id = Connection.requestId(&id_buffer, number);

        try ctx.transport.writeRequest(ctx.io, ctx.arena, id, method, M.Params, params, stringify_options);
        pending.done.wait(ctx.io) catch |err| switch (err) {
            error.Canceled => {
                ctx.sendNotification("notifications/cancelled", types.CancelledNotificationParams, .{
                    .requestId = id,
                    .reason = "The request was canceled by the server",
                }) catch {};
                return error.Canceled;
            },
        };

        if (pending.out_of_memory) return error.OutOfMemory;
        const json_message = pending.response orelse return error.ConnectionClosed;
        const message = std.json.parseFromSliceLeaky(json_rpc.JsonRPCMessage, ctx.arena, json_message, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always, // `json_message` is freed before returning
        }) catch return error.InvalidResponse;
        const response = switch (message) {
            .response => |response| response,
            .request, .notification => return error.InvalidResponse,
        };
        switch (response.result_or_error) {
            .@"error" => |err| {
                ctx.response_error = err;
                return error.RequestFailed;
            },
            .result => |result| return std.json.parseFromValueLeaky(M.Result, ctx.arena, result orelse .null, .{
                .ignore_unknown_fields = true,
            }) catch error.InvalidResponse,
        }
    }

    /// Writes the response to the current request. The request is unregistered
    /// first, so that the client can reuse its id and slot right away.
    fn respond(ctx: *Context, comptime Result: type, result: Result) (Transport.WriteError || std.mem.Allocator.Error)!void {
        if (ctx.in_flight) |in_flight| ctx.connection.removeInFlight(ctx.io, in_flight);
        try ctx.transport.writeResponse(ctx.io, ctx.arena, ctx.request_id, Result, result, stringify_options);
    }

    /// Like `respond`, with an error response.
    fn respondError(ctx: *Context, err: json_rpc.JsonRPCMessage.Response.Error) (Transport.WriteError || std.mem.Allocator.Error)!void {
        if (ctx.in_flight) |in_flight| ctx.connection.removeInFlight(ctx.io, in_flight);
        try ctx.transport.writeErrorResponse(ctx.io, ctx.arena, ctx.request_id, err, stringify_options);
    }

    /// Returns `err` and reports the formatted message instead of the error
    /// name if the handler returns `err`.
    pub fn fail(ctx: *Context, err: anyerror, comptime fmt: []const u8, args: anytype) anyerror {
        ctx.error_message = std.fmt.allocPrint(ctx.arena, fmt, args) catch null;
        ctx.error_message_for = err;
        return err;
    }

    /// The message to report for `err`. Invalid UTF-8 is replaced with U+FFFD.
    fn errorMessage(ctx: *Context, err: anyerror) std.mem.Allocator.Error![]const u8 {
        const matches = if (ctx.error_message_for) |failed| failed == err else false;
        const message = if (matches) ctx.error_message orelse @errorName(err) else @errorName(err);
        return sanitizeUtf8(ctx.arena, message);
    }
};

/// Returns a server type for the given `Handler` and comptime `config`.
///
/// `config` is a struct literal with the following fields:
///
/// - `.name: []const u8` (required)
/// - `.version: []const u8` (required)
/// - `.title: []const u8`
/// - `.description: []const u8`
/// - `.instructions: []const u8`
/// - `.concurrency`: `.serial` (default) handles one message at a time.
///   `.concurrent` handles each request in its own `Io` task, so slow
///   requests do not block others, `notifications/cancelled` cancels a request
///   (its handler receives `error.Canceled` from its next `Io` call) and
///   `Context.request` can wait for responses from the client. Handlers must
///   then be thread-safe. Requires an `Io` implementation with concurrency
///   (e.g. `std.Io.Threaded`), otherwise requests are handled serially.
/// - `.max_concurrent_requests: usize` (default 64): further requests are
///   rejected with a JSON-RPC error until others finish. Each request uses two
///   `Io` tasks (one owns the other so that it can be canceled); requests are
///   also rejected when the `Io` runs out of concurrency.
/// - `.shutdown_timeout_ms: u64` (default 5000): when the input ends, how long
///   requests in flight may still run before they are canceled.
/// - `.ignore_unknown_arguments: bool` (default `true`): the default for the
///   tools and prompts that do not set it themselves, see below.
/// - `.tools`: a tuple of tool definitions:
///   - `.name: []const u8` (required)
///   - `.call: fn` (required) — the arguments struct is inferred from the
///     function signature and its JSON Schema is generated with `schema.generateObject`.
///     The function may return `types.CallToolResult`, `[]const u8` (text
///     content), `types.ContentBlock`, `[]const types.ContentBlock`, `void`, or
///     any other JSON serializable type. Structs are returned as structured
///     content and also produce an `outputSchema`. Errors are reported as tool
///     errors (`isError = true`).
///   - `.title: []const u8`
///   - `.description: []const u8`
///   - `.annotations`: fields of `types.ToolAnnotations`
///   - `.Args: type` — optional, must match the inferred arguments type
///   - `.ignore_unknown_arguments: bool` — whether arguments (also nested
///     fields) that the arguments struct does not declare are ignored. If
///     `false`, they make the call fail with a tool error and the input schema
///     declares `"additionalProperties":false`. Defaults to the server's
///     `.ignore_unknown_arguments`.
/// - `.prompts`: a tuple of prompt definitions:
///   - `.name: []const u8` (required)
///   - `.call: fn` (required) — the arguments struct may only contain string
///     fields (`[]const u8` or `?[]const u8`). The function may return
///     `types.GetPromptResult`, `[]const types.PromptMessage` or `[]const u8`
///     (a single user message).
///   - `.title: []const u8`
///   - `.description: []const u8`
///   - `.ignore_unknown_arguments: bool` — like for tools; if `false`, unknown
///     arguments are rejected with an invalid params error.
pub fn Server(comptime Handler: type, comptime config: anytype) type {
    const Config = @TypeOf(config);
    const tool_defs = if (@hasField(Config, "tools")) config.tools else .{};
    const prompt_defs = if (@hasField(Config, "prompts")) config.prompts else .{};

    comptime validateDefinitions(Handler, tool_defs, "tool");
    comptime validateDefinitions(Handler, prompt_defs, "prompt");

    return struct {
        handler: *Handler,
        connection: Connection = .{},

        const Self = @This();

        pub const concurrency: Connection.Mode = if (@hasField(Config, "concurrency")) config.concurrency else .serial;
        pub const max_concurrent_requests: usize = if (@hasField(Config, "max_concurrent_requests")) config.max_concurrent_requests else 64;
        pub const shutdown_timeout_ms: u64 = if (@hasField(Config, "shutdown_timeout_ms")) config.shutdown_timeout_ms else 5000;
        pub const ignore_unknown_arguments: bool = if (@hasField(Config, "ignore_unknown_arguments")) config.ignore_unknown_arguments else true;

        /// Whether the tool or prompt definition `def` ignores unknown arguments.
        fn ignoresUnknownArguments(comptime def: anytype) bool {
            return if (@hasField(@TypeOf(def), "ignore_unknown_arguments")) def.ignore_unknown_arguments else ignore_unknown_arguments;
        }

        pub const server_info: types.Implementation = .{
            .name = config.name,
            .version = config.version,
            .title = optionalField(config, "title"),
            .description = optionalField(config, "description"),
        };

        pub const instructions: ?[]const u8 = optionalField(config, "instructions");

        /// The result of `tools/list`, generated at comptime.
        pub const tools: []const types.Tool = &tool_list;
        const tool_list: [tool_defs.len]types.Tool = blk: {
            var list: [tool_defs.len]types.Tool = undefined;
            for (&list, tool_defs) |*tool, def| {
                const Result = PayloadType(FunctionReturnType(def.call));
                tool.* = .{
                    .name = def.name,
                    .title = optionalField(def, "title"),
                    .description = optionalField(def, "description"),
                    .inputSchema = .{ .raw = if (ignoresUnknownArguments(def))
                        schema.generateObject(ArgsType(Handler, def))
                    else
                        schema.generateClosedObject(ArgsType(Handler, def)) },
                    .outputSchema = if (hasStructuredOutput(Result)) .{ .raw = schema.generateObject(Result) } else null,
                    .annotations = if (@hasField(@TypeOf(def), "annotations")) coerceStruct(types.ToolAnnotations, def.annotations) else null,
                };
            }
            break :blk list;
        };

        /// The result of `prompts/list`, generated at comptime.
        pub const prompts: []const types.Prompt = &prompt_list;
        const prompt_list: [prompt_defs.len]types.Prompt = blk: {
            var list: [prompt_defs.len]types.Prompt = undefined;
            for (&list, prompt_defs) |*prompt, def| {
                const Args = ArgsType(Handler, def);
                prompt.* = .{
                    .name = def.name,
                    .title = optionalField(def, "title"),
                    .description = optionalField(def, "description"),
                    .arguments = if (Args == void) null else promptArguments(Args),
                };
            }
            break :blk list;
        };

        pub const capabilities: types.ServerCapabilities = .{
            .logging = .{},
            .completions = if (@hasDecl(Handler, "completion/complete")) .{} else null,
            .prompts = if (prompt_defs.len != 0 or @hasDecl(Handler, "prompts/list")) .{} else null,
            .resources = if (@hasDecl(Handler, "resources/list") or
                @hasDecl(Handler, "resources/read") or
                @hasDecl(Handler, "resources/templates/list"))
                .{ .subscribe = if (@hasDecl(Handler, "resources/subscribe")) true else null }
            else
                null,
            .tools = if (tool_defs.len != 0 or @hasDecl(Handler, "tools/list")) .{} else null,
        };

        pub fn init(handler: *Handler) Self {
            return .{ .handler = handler };
        }

        /// The response to `initialize` that is sent unless the `Handler`
        /// implements `initialize` itself. Can be used as a starting point in
        /// a custom `initialize` implementation.
        pub fn defaultInitializeResult(params: types.InitializeRequestParams) types.InitializeResult {
            return .{
                .protocolVersion = negotiateProtocolVersion(params.protocolVersion),
                .capabilities = capabilities,
                .serverInfo = server_info,
                .instructions = instructions,
            };
        }

        /// If the server supports the requested protocol version, it responds
        /// with the same version. Otherwise, it responds with the latest version
        /// it supports.
        pub fn negotiateProtocolVersion(requested: []const u8) []const u8 {
            return if (types.isSupportedProtocolVersion(requested)) requested else types.latest_protocol_version;
        }

        /// Reads and handles messages until the transport reaches the end of
        /// the stream (e.g. stdin has been closed). With `.concurrency =
        /// .concurrent`, waits for the requests in flight before returning.
        /// When it returns, the connection is reset, so that `run` can be
        /// called again for another session.
        pub fn run(self: *Self, io: std.Io, gpa: std.mem.Allocator, transport: *Transport) !void {
            self.connection.gpa = gpa;
            defer self.connection.reset();
            return switch (concurrency) {
                .serial => self.runSerial(io, gpa, transport),
                .concurrent => self.runConcurrent(io, gpa, transport),
            };
        }

        fn runSerial(self: *Self, io: std.Io, gpa: std.mem.Allocator, transport: *Transport) !void {
            while (true) {
                const json_message = transport.readJsonMessage(io, gpa) catch |err| switch (err) {
                    error.EndOfStream => return,
                    error.MessageTooLong => {
                        log.warn("skipped a message that exceeds the transport's size limit", .{});
                        try writeFallbackError(io, transport, null, .invalid_request, "Message too long");
                        continue;
                    },
                    else => |e| return e,
                };
                defer gpa.free(json_message);

                try self.handleMessage(io, gpa, transport, json_message);
            }
        }

        /// Handles a single JSON-RPC message. Responses and notifications are
        /// written to `transport`. This function is independent of the
        /// framing so that it can be reused by other transports (e.g. HTTP).
        ///
        /// Running out of memory while handling a request is reported to the
        /// client as an `internal_error` instead of being returned.
        ///
        /// Requests other than `initialize` and `ping` are rejected until this
        /// `Server` has answered `initialize` (keep one `Server` per session,
        /// or call `connection.markInitialized` for a session initialized
        /// elsewhere).
        pub fn handleMessage(
            self: *Self,
            io: std.Io,
            gpa: std.mem.Allocator,
            transport: *Transport,
            json_message: []const u8,
        ) Transport.WriteError!void {
            self.connection.gpa = gpa;
            var arena_allocator: std.heap.ArenaAllocator = .init(gpa);
            defer arena_allocator.deinit();

            var kind: MessageKind = .unknown;
            _ = self.handleMessageInner(io, arena_allocator.allocator(), transport, json_message, &kind, false) catch |err|
                return handleOutOfMemory(io, transport, kind, err);
        }

        fn handleOutOfMemory(io: std.Io, transport: *Transport, kind: MessageKind, err: (Transport.WriteError || std.mem.Allocator.Error)) Transport.WriteError!void {
            switch (err) {
                error.OutOfMemory => {
                    log.warn("ran out of memory while handling a message", .{});
                    switch (kind) {
                        // Like a parse error: the id cannot be determined.
                        .unknown => try writeFallbackError(io, transport, null, .internal_error, "OutOfMemory"),
                        .request => |id| try writeFallbackError(io, transport, id, .internal_error, "OutOfMemory"),
                        // Notifications and responses must not be answered.
                        .other => {},
                    }
                },
                else => |e| return e,
            }
        }

        const Outcome = union(enum) {
            handled,
            /// The request should be handled concurrently.
            spawn: json_rpc.JsonRPCMessage.Request,
        };

        fn handleMessageInner(
            self: *Self,
            io: std.Io,
            arena: std.mem.Allocator,
            transport: *Transport,
            json_message: []const u8,
            kind: *MessageKind,
            /// Return requests that should be handled concurrently instead of handling them.
            allow_spawn: bool,
        ) (Transport.WriteError || std.mem.Allocator.Error)!Outcome {
            const value = std.json.parseFromSliceLeaky(std.json.Value, arena, json_message, .{}) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                log.debug("failed to parse message: {}", .{err});
                try transport.writeErrorResponse(io, arena, null, .{ .code = .parse_error, .message = "Parse error" }, stringify_options);
                return .handled;
            };
            kind.* = classify(value);

            const message = std.json.parseFromValueLeaky(json_rpc.JsonRPCMessage, arena, value, .{ .ignore_unknown_fields = true }) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                log.debug("received an invalid message: {}", .{err});
                const id: ?json_rpc.ID = switch (kind.*) {
                    .request => |id| id,
                    .unknown, .other => null,
                };
                try transport.writeErrorResponse(io, arena, id, .{ .code = .invalid_request, .message = "Invalid Request" }, stringify_options);
                return .handled;
            };

            var ctx: Context = .{
                .io = io,
                .arena = arena,
                .transport = transport,
                .connection = &self.connection,
                .request_id = null,
                .progress_token = null,
            };

            switch (message) {
                .request => |request| {
                    if (allow_spawn and !handledInline(request.method) and self.connection.isInitialized()) {
                        return .{ .spawn = request };
                    }
                    ctx.request_id = request.id;
                    ctx.progress_token = extractProgressToken(request.params);
                    try self.handleRequest(&ctx, request);
                },
                .notification => |notification| self.handleNotification(&ctx, notification),
                .response => |response| {
                    // A response to a request sent with `Context.request`?
                    const delivered = if (response.id) |id| self.connection.deliverResponse(io, id, json_message) else false;
                    if (!delivered and @hasDecl(Handler, "onResponse")) {
                        toErrorUnion(callInjected(self.handler, &ctx, Handler.onResponse, response)) catch |err| {
                            log.warn("failed to handle response: {}", .{err});
                        };
                    }
                },
            }
            return .handled;
        }

        /// Methods that change how later requests are handled (or check
        /// responsiveness) are handled by the reading task, in order.
        fn handledInline(method: []const u8) bool {
            return allowedBeforeInitialize(method) or std.mem.eql(u8, method, "logging/setLevel");
        }

        fn allowedBeforeInitialize(method: []const u8) bool {
            return std.mem.eql(u8, method, "initialize") or std.mem.eql(u8, method, "ping");
        }

        fn runConcurrent(self: *Self, io: std.Io, gpa: std.mem.Allocator, transport: *Transport) !void {
            // Without concurrency, handle messages one after another; requests
            // to the client are then unavailable instead of deadlocking.
            var probe = io.concurrent(noop, .{}) catch {
                log.warn("the Io implementation has no concurrency, handling requests serially", .{});
                return self.runSerial(io, gpa, transport);
            };
            probe.await(io);

            // Responses and notifications are written by many tasks.
            var thread_safe: Transport.ThreadSafe(.{ .thread_safe_read = false, .thread_safe_write = true }) = .init(transport);
            const out = &thread_safe.transport;

            var group: std.Io.Group = .init;
            defer {
                // Requests waiting for a response from the client fail now.
                self.connection.close(io);
                // Give requests in flight time to finish, then cancel them.
                self.connection.idle.waitTimeout(io, .{ .duration = .{
                    .raw = .fromMilliseconds(@intCast(shutdown_timeout_ms)),
                    .clock = .awake,
                } }) catch {};
                group.cancel(io);
            }

            while (true) {
                const json_message = out.readJsonMessage(io, gpa) catch |err| switch (err) {
                    error.EndOfStream => return,
                    error.MessageTooLong => {
                        log.warn("skipped a message that exceeds the transport's size limit", .{});
                        try writeFallbackError(io, out, null, .invalid_request, "Message too long");
                        continue;
                    },
                    else => |e| return e,
                };
                try self.dispatch(io, gpa, out, json_message, &group);
            }
        }

        fn noop() void {}

        /// A request that is handled concurrently. Owns its message.
        const RequestTask = struct {
            server: *Self,
            io: std.Io,
            gpa: std.mem.Allocator,
            transport: *Transport,
            json_message: []u8,
            arena_allocator: std.heap.ArenaAllocator,
            request: json_rpc.JsonRPCMessage.Request,
            /// Its id points into the request, i.e. the arena or the message.
            in_flight: Connection.InFlight,

            fn destroy(task: *RequestTask) void {
                task.server.connection.removeInFlight(task.io, &task.in_flight);
                task.arena_allocator.deinit();
                task.gpa.free(task.json_message);
                task.gpa.destroy(task);
            }
        };

        /// Handles notifications, responses and the methods in `handledInline`
        /// right away and spawns a task for other requests. Takes ownership of
        /// `json_message`.
        fn dispatch(self: *Self, io: std.Io, gpa: std.mem.Allocator, transport: *Transport, json_message: []u8, group: *std.Io.Group) Transport.WriteError!void {
            var arena_allocator: std.heap.ArenaAllocator = .init(gpa);
            var handed_off = false;
            defer if (!handed_off) {
                arena_allocator.deinit();
                gpa.free(json_message);
            };

            var kind: MessageKind = .unknown;
            const outcome = self.handleMessageInner(io, arena_allocator.allocator(), transport, json_message, &kind, true) catch |err|
                return handleOutOfMemory(io, transport, kind, err);
            const request = switch (outcome) {
                .handled => return,
                .spawn => |request| request,
            };

            const task = gpa.create(RequestTask) catch return handleOutOfMemory(io, transport, kind, error.OutOfMemory);
            // The parsed request points into the arena and the message, which
            // now belong to the task. (Moving the arena is fine: only its
            // buffers are referenced.)
            task.* = .{
                .server = self,
                .io = io,
                .gpa = gpa,
                .transport = transport,
                .json_message = json_message,
                .arena_allocator = arena_allocator,
                .request = request,
                .in_flight = .{ .id = request.id },
            };
            handed_off = true;
            var spawned = false;
            defer if (!spawned) task.destroy();

            self.connection.addInFlight(io, &task.in_flight, max_concurrent_requests) catch |err| switch (err) {
                error.OutOfMemory => return handleOutOfMemory(io, transport, kind, error.OutOfMemory),
                error.DuplicateId => return writeFallbackError(io, transport, request.id, .invalid_request, "A request with this id is already in progress"),
                error.TooManyRequests => return writeFallbackError(io, transport, request.id, server_busy, "Too many concurrent requests"),
            };
            group.concurrent(io, requestTask, .{task}) catch |err| switch (err) {
                error.ConcurrencyUnavailable => return writeFallbackError(io, transport, request.id, server_busy, "Too many concurrent requests"),
            };
            spawned = true;
        }

        /// Owns the handler's task, so that it can be canceled.
        fn requestTask(task: *RequestTask) void {
            const io = task.io;
            defer task.destroy();
            var future = io.concurrent(runRequest, .{task}) catch {
                writeFallbackError(io, task.transport, task.request.id, server_busy, "Too many concurrent requests") catch |err| {
                    log.warn("failed to write a response: {}", .{err});
                };
                return;
            };
            // Set when the handler finished or the client canceled the request.
            task.in_flight.done.wait(io) catch {
                // The server is shutting down.
                future.cancel(io);
                return;
            };
            if (task.in_flight.canceled.load(.acquire)) future.cancel(io) else future.await(io);
        }

        fn runRequest(task: *RequestTask) void {
            const io = task.io;
            defer task.in_flight.done.set(io);
            var ctx: Context = .{
                .io = io,
                .arena = task.arena_allocator.allocator(),
                .transport = task.transport,
                .connection = &task.server.connection,
                .request_id = task.request.id,
                .progress_token = extractProgressToken(task.request.params),
                .in_flight = &task.in_flight,
            };
            task.server.handleRequest(&ctx, task.request) catch |err| switch (err) {
                error.OutOfMemory => {
                    task.server.connection.removeInFlight(io, &task.in_flight);
                    handleOutOfMemory(io, task.transport, .{ .request = task.request.id }, error.OutOfMemory) catch |e| {
                        log.warn("failed to write a response: {}", .{e});
                    };
                },
                else => log.warn("failed to write a response: {}", .{err}),
            };
        }

        fn handleRequest(self: *Self, ctx: *Context, request: json_rpc.JsonRPCMessage.Request) !void {
            const is_initialize = std.mem.eql(u8, request.method, "initialize");
            if (is_initialize and !self.connection.beginInitialize()) {
                return ctx.respondError(.{ .code = .invalid_request, .message = "Server already initialized" });
            }
            // No effect once `initialize` succeeded.
            defer if (is_initialize) self.connection.abortInitialize();
            if (!is_initialize and !self.connection.isInitialized() and !allowedBeforeInitialize(request.method)) {
                return ctx.respondError(.{ .code = .invalid_request, .message = "Server not initialized" });
            }
            inline for (comptime std.meta.declarations(types.client_requests)) |method| {
                if ((comptime isImplemented(method)) and std.mem.eql(u8, request.method, method)) {
                    return self.handleKnownRequest(method, ctx, request);
                }
            }
            const message = try std.fmt.allocPrint(ctx.arena, "Method not found: {s}", .{request.method});
            try ctx.respondError(.{ .code = .method_not_found, .message = message });
        }

        fn handleKnownRequest(self: *Self, comptime method: []const u8, ctx: *Context, request: json_rpc.JsonRPCMessage.Request) !void {
            const M = @field(types.client_requests, method);

            const params: M.Params = if (M.Params == void) {} else std.json.parseFromValueLeaky(
                M.Params,
                ctx.arena,
                paramsOrEmpty(request.params),
                .{ .ignore_unknown_fields = true },
            ) catch |err| {
                const message = try std.fmt.allocPrint(ctx.arena, "Invalid params: {s}", .{@errorName(err)});
                return ctx.respondError(.{ .code = .invalid_params, .message = message });
            };

            const result_or_error = if (@hasDecl(Handler, method)) blk: {
                const result = callInjected(self.handler, ctx, @field(Handler, method), params);
                if (PayloadType(@TypeOf(result)) != M.Result) {
                    @compileError(std.fmt.comptimePrint(
                        \\The '{}.{f}' function has an unexpected result type:
                        \\
                        \\Expected: {}
                        \\Actual:   {}
                    , .{ Handler, std.zig.fmtId(method), M.Result, PayloadType(@TypeOf(result)) }));
                }
                const result_or_error = toErrorUnion(result);
                // Keep the server state in sync when the Handler overrides a stateful method.
                if (comptime std.mem.eql(u8, method, "logging/setLevel")) {
                    if (result_or_error) |_| self.connection.setLogLevel(params.level) else |_| {}
                }
                break :blk result_or_error;
            } else self.builtin(method, ctx, params);

            // Requests canceled by the client are not answered.
            if (ctx.isCanceled()) return;
            if (result_or_error) |result| {
                checkJson(result) catch |err| {
                    log.warn("invalid result for '{s}' request: {s}", .{ method, jsonValueErrorMessage(err) });
                    return ctx.respondError(.{
                        .code = .internal_error,
                        .message = try std.fmt.allocPrint(ctx.arena, "Invalid result: {s}", .{jsonValueErrorMessage(err)}),
                    });
                };
                try ctx.respond(M.Result, result);
                // Only once the client got a successful response.
                if (comptime std.mem.eql(u8, method, "initialize")) self.connection.markInitialized(params);
            } else |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                const code = errorCode(err);
                if (code == .internal_error) {
                    log.warn("failed to handle '{s}' request: {}", .{ method, err });
                } else {
                    log.debug("failed to handle '{s}' request: {}", .{ method, err });
                }
                try ctx.respondError(.{
                    .code = code,
                    .message = try ctx.errorMessage(err),
                });
            }
        }

        /// Whether the request `method` is handled by the `Handler` or the server itself.
        pub fn isImplemented(comptime method: []const u8) bool {
            if (@hasDecl(Handler, method)) return true;
            const eql = std.mem.eql;
            if (eql(u8, method, "initialize") or eql(u8, method, "ping") or eql(u8, method, "logging/setLevel")) return true;
            if (eql(u8, method, "tools/list") or eql(u8, method, "tools/call")) return tool_defs.len != 0;
            if (eql(u8, method, "prompts/list") or eql(u8, method, "prompts/get")) return prompt_defs.len != 0;
            return false;
        }

        fn builtin(
            self: *Self,
            comptime method: []const u8,
            ctx: *Context,
            params: @field(types.client_requests, method).Params,
        ) anyerror!@field(types.client_requests, method).Result {
            if (comptime std.mem.eql(u8, method, "initialize")) return defaultInitializeResult(params);
            if (comptime std.mem.eql(u8, method, "ping")) return .{};
            if (comptime std.mem.eql(u8, method, "logging/setLevel")) {
                self.connection.setLogLevel(params.level);
                return .{};
            }
            if (comptime std.mem.eql(u8, method, "tools/list")) return .{ .tools = tools };
            if (comptime std.mem.eql(u8, method, "tools/call")) return self.callTool(ctx, params);
            if (comptime std.mem.eql(u8, method, "prompts/list")) return .{ .prompts = prompts };
            if (comptime std.mem.eql(u8, method, "prompts/get")) return self.getPrompt(ctx, params);
            comptime unreachable; // see `isImplemented`
        }

        fn callTool(self: *Self, ctx: *Context, params: types.CallToolRequestParams) anyerror!types.CallToolResult {
            inline for (tool_defs) |def| {
                if (std.mem.eql(u8, params.name, def.name)) {
                    return self.invokeTool(def, ctx, params.arguments);
                }
            }
            return ctx.fail(error.InvalidParams, "Unknown tool: {s}", .{params.name});
        }

        fn invokeTool(self: *Self, comptime def: anytype, ctx: *Context, arguments: ?std.json.Value) (std.mem.Allocator.Error || error{Canceled})!types.CallToolResult {
            const Args = ArgsType(Handler, def);
            const args: Args = if (Args == void) {} else std.json.parseFromValueLeaky(
                Args,
                ctx.arena,
                paramsOrEmpty(arguments),
                .{ .ignore_unknown_fields = comptime ignoresUnknownArguments(def) },
            ) catch |err| {
                return toolError(ctx.arena, "Invalid arguments for tool '{s}': {s}", .{ def.name, @errorName(err) });
            };

            const result = toErrorUnion(callInjected(self.handler, ctx, def.call, args)) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                // Not answered at all, see `handleKnownRequest`.
                if (ctx.isCanceled()) return error.Canceled;
                return toolError(ctx.arena, "{s}", .{try ctx.errorMessage(err)});
            };
            checkJson(result) catch |err| return toolError(ctx.arena, "Invalid tool result: {s}", .{jsonValueErrorMessage(err)});
            return try toCallToolResult(ctx.arena, result);
        }

        fn getPrompt(self: *Self, ctx: *Context, params: types.GetPromptRequestParams) anyerror!types.GetPromptResult {
            inline for (prompt_defs) |def| {
                if (std.mem.eql(u8, params.name, def.name)) {
                    const Args = ArgsType(Handler, def);
                    const args: Args = if (Args == void) {} else std.json.parseFromValueLeaky(
                        Args,
                        ctx.arena,
                        paramsOrEmpty(params.arguments),
                        .{ .ignore_unknown_fields = comptime ignoresUnknownArguments(def) },
                    ) catch |err| {
                        return ctx.fail(error.InvalidParams, "Invalid arguments for prompt '{s}': {s}", .{ def.name, @errorName(err) });
                    };
                    const result = try toErrorUnion(callInjected(self.handler, ctx, def.call, args));
                    return toGetPromptResult(ctx.arena, result);
                }
            }
            return ctx.fail(error.InvalidParams, "Unknown prompt: {s}", .{params.name});
        }

        fn handleNotification(self: *Self, ctx: *Context, notification: json_rpc.JsonRPCMessage.Notification) void {
            if (std.mem.eql(u8, notification.method, "notifications/cancelled")) {
                if (std.json.parseFromValueLeaky(types.CancelledNotificationParams, ctx.arena, paramsOrEmpty(notification.params), .{
                    .ignore_unknown_fields = true,
                })) |params| {
                    if (params.requestId) |id| self.connection.cancelInFlight(ctx.io, id);
                } else |_| {}
            }
            inline for (comptime std.meta.declarations(types.client_notifications)) |method| {
                if (@hasDecl(Handler, method) and std.mem.eql(u8, notification.method, method)) {
                    const M = @field(types.client_notifications, method);
                    const params: M.Params = if (M.Params == void) {} else std.json.parseFromValueLeaky(
                        M.Params,
                        ctx.arena,
                        paramsOrEmpty(notification.params),
                        .{ .ignore_unknown_fields = true },
                    ) catch |err| {
                        log.debug("invalid params for '{s}' notification: {}", .{ method, err });
                        return;
                    };
                    const result = callInjected(self.handler, ctx, @field(Handler, method), params);
                    if (PayloadType(@TypeOf(result)) != void) {
                        @compileError(std.fmt.comptimePrint("The '{}.{f}' function must return void", .{ Handler, std.zig.fmtId(method) }));
                    }
                    toErrorUnion(result) catch |err| {
                        log.warn("failed to handle '{s}' notification: {}", .{ method, err });
                    };
                    return;
                }
            }
        }
    };
}

fn validateDefinitions(comptime Handler: type, comptime defs: anytype, comptime kind: []const u8) void {
    const info = @typeInfo(@TypeOf(defs));
    if (info != .@"struct" or !info.@"struct".is_tuple) {
        @compileError("expected the " ++ kind ++ "s to be a tuple, e.g. `.{ .{ .name = ..., .call = ... } }`");
    }
    for (defs, 0..) |def, i| {
        if (!@hasField(@TypeOf(def), "name")) @compileError(std.fmt.comptimePrint("{s} #{d} is missing the `.name` field", .{ kind, i }));
        if (!@hasField(@TypeOf(def), "call")) @compileError(kind ++ " '" ++ def.name ++ "' is missing the `.call` field");
        for (defs, 0..) |other, j| {
            if (j < i and std.mem.eql(u8, other.name, def.name)) @compileError("duplicate " ++ kind ++ " name '" ++ def.name ++ "'");
        }
        _ = ArgsType(Handler, def);
    }
}

fn optionalField(comptime value: anytype, comptime name: []const u8) ?[]const u8 {
    return if (@hasField(@TypeOf(value), name)) @field(value, name) else null;
}

/// Copies the fields of the struct literal `value` into a `T`.
fn coerceStruct(comptime T: type, comptime value: anytype) T {
    if (@TypeOf(value) == T) return value;
    var result: T = .{};
    for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        @field(result, name) = @field(value, name);
    }
    return result;
}

fn promptArguments(comptime Args: type) []const types.PromptArgument {
    const info = @typeInfo(Args).@"struct";
    var list: [info.field_names.len]types.PromptArgument = undefined;
    for (&list, info.field_names, info.field_types, info.field_attrs) |*argument, name, FieldType, attrs| {
        if (FieldType != []const u8 and FieldType != ?[]const u8) {
            @compileError("prompt argument '" ++ name ++ "' of " ++ @typeName(Args) ++ " must be of type `[]const u8` or `?[]const u8`");
        }
        const description: ?[]const u8 = if (@hasDecl(Args, "descriptions") and @hasField(@TypeOf(Args.descriptions), name))
            @field(Args.descriptions, name)
        else
            null;
        argument.* = .{
            .name = name,
            .description = description,
            .required = FieldType == []const u8 and attrs.default_value_ptr == null,
        };
    }
    const final = list;
    return &final;
}

pub const JsonValueError = error{
    /// `inf` and `nan` cannot be represented in JSON.
    NonFiniteNumber,
    /// `std.json` serializes byte strings that are not valid UTF-8 as arrays of numbers.
    InvalidUtf8,
    /// `std.json` cannot serialize documents nested deeper than 256 levels.
    TooDeeplyNested,
    /// `types.Json.raw` is written verbatim, a newline would break the message framing.
    NewlineInRawJson,
};

/// The maximum nesting depth of a value inside a message. `std.json` supports
/// 256 levels; the rest is left for the JSON-RPC envelope around the value.
pub const max_value_depth = 200;

fn jsonValueErrorMessage(err: JsonValueError) []const u8 {
    return switch (err) {
        error.NonFiniteNumber => "contains a non-finite number (inf or nan), which cannot be represented in JSON",
        error.InvalidUtf8 => "contains a string that is not valid UTF-8",
        error.TooDeeplyNested => std.fmt.comptimePrint("is nested more than {d} levels deep", .{max_value_depth}),
        error.NewlineInRawJson => "contains raw JSON with a newline character",
    };
}

/// Verifies that `value` serializes to the JSON its schema promises and that
/// `std.json` can serialize it.
fn checkJson(value: anytype) JsonValueError!void {
    return checkJsonDepth(value, 0);
}

fn checkJsonDepth(value: anytype, depth: usize) JsonValueError!void {
    const T = @TypeOf(value);
    if (T == std.json.Value) {
        switch (value) {
            .float => |float| if (!std.math.isFinite(float)) return error.NonFiniteNumber,
            .string, .number_string => |string| try checkString(string),
            .array => |array| {
                try checkDepth(depth + 1);
                for (array.items) |item| try checkJsonDepth(item, depth + 1);
            },
            .object => |object| {
                try checkDepth(depth + 1);
                for (object.keys(), object.values()) |key, item| {
                    try checkString(key);
                    try checkJsonDepth(item, depth + 1);
                }
            },
            .null, .bool, .integer => {},
        }
        return;
    }
    if (T == types.Json) {
        switch (value) {
            // Written verbatim, so its nesting does not count towards `std.json`'s limit.
            .raw => |raw| {
                if (std.mem.findAny(u8, raw, "\r\n") != null) return error.NewlineInRawJson;
                try checkString(raw);
            },
            .value => |inner| try checkJsonDepth(inner, depth),
        }
        return;
    }
    switch (@typeInfo(T)) {
        .float => if (!std.math.isFinite(value)) return error.NonFiniteNumber,
        .comptime_float => if (!std.math.isFinite(@as(f64, value))) return error.NonFiniteNumber,
        .optional => if (value) |payload| try checkJsonDepth(payload, depth),
        .array => |info| if (info.child == u8) try checkString(&value) else {
            try checkDepth(depth + 1);
            for (value) |item| try checkJsonDepth(item, depth + 1);
        },
        .pointer => |info| switch (info.size) {
            .slice => if (info.child == u8) try checkString(value) else {
                try checkDepth(depth + 1);
                for (value) |item| try checkJsonDepth(item, depth + 1);
            },
            .one => switch (@typeInfo(info.child)) {
                .@"opaque" => {},
                else => try checkJsonDepth(value.*, depth),
            },
            .many, .c => {},
        },
        .@"struct" => |info| {
            if (!checksContents(T)) return;
            try checkDepth(depth + 1);
            inline for (info.field_names) |name| try checkJsonDepth(@field(value, name), depth + 1);
        },
        // Unions serialize as an object around their payload (or as the payload
        // itself), so counting one level is an upper bound for both.
        .@"union" => |info| if (info.tag_type != null and checksContents(T)) {
            try checkDepth(depth + 1);
            switch (value) {
                inline else => |payload| try checkJsonDepth(payload, depth + 1),
            }
        },
        else => {},
    }
}

/// The serialization of a type with a custom `jsonStringify` is unknown, so its
/// contents are only checked if it declares `json_check_payload`, i.e. that it
/// serializes its fields (or active payload) unchanged.
fn checksContents(comptime T: type) bool {
    return !std.meta.hasFn(T, "jsonStringify") or @hasDecl(T, "json_check_payload");
}

fn checkDepth(depth: usize) JsonValueError!void {
    if (depth > max_value_depth) return error.TooDeeplyNested;
}

fn checkString(string: []const u8) JsonValueError!void {
    if (!std.unicode.utf8ValidateSlice(string)) return error.InvalidUtf8;
}

test checkJson {
    try checkJson(.{ .a = 1.5, .b = "text", .c = @as(?f64, null) });
    try checkJson(types.ContentBlock.initText("héllo"));

    try std.testing.expectError(error.NonFiniteNumber, checkJson(std.math.inf(f64)));
    try std.testing.expectError(error.NonFiniteNumber, checkJson(.{ .xs = &[_]f32{ 1, std.math.nan(f32) } }));
    try std.testing.expectError(error.InvalidUtf8, checkJson(types.ContentBlock.initText("caf\xe9")));

    var object: std.json.ObjectMap = .empty;
    defer object.deinit(std.testing.allocator);
    try object.put(std.testing.allocator, "k", .{ .float = std.math.inf(f64) });
    try std.testing.expectError(error.NonFiniteNumber, checkJson(std.json.Value{ .object = object }));
}

/// The JSON-RPC error code for requests that are rejected because the server
/// is at capacity.
const server_busy: json_rpc.JsonRPCMessage.Response.Error.Code = @fromBackingInt(-32000);

/// What is known about a message, used to decide whether it can be answered.
const MessageKind = union(enum) {
    /// Not (yet) known to be a request, notification or response. Answered
    /// like a parse error or invalid request: with a `null` id.
    unknown,
    request: json_rpc.ID,
    /// A notification or response, which must not be answered.
    other,
};

fn classify(value: std.json.Value) MessageKind {
    if (recoverId(value)) |id| return .{ .request = id };
    if (value != .object) return .unknown;
    const has_method = value.object.get("method") != null;
    const has_id = value.object.get("id") != null;
    // A `method` with an unusable id (e.g. `null` or `1.5`) is an invalid request.
    if (has_method and has_id) return .unknown;
    return .other;
}

test classify {
    var arena_allocator: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_allocator.deinit();
    const arena = arena_allocator.allocator();
    const cases = [_]struct { []const u8, std.meta.Tag(MessageKind) }{
        .{ "{\"id\":1,\"method\":\"ping\"}", .request },
        .{ "{\"method\":\"notifications/initialized\"}", .other },
        .{ "{\"id\":1,\"result\":{}}", .other },
        .{ "{\"id\":1.5,\"method\":\"ping\"}", .unknown },
        .{ "{\"id\":null,\"method\":\"ping\"}", .unknown },
        .{ "[{\"id\":1,\"method\":\"ping\"}]", .unknown },
        .{ "5", .unknown },
    };
    for (cases) |case| {
        const value = try std.json.parseFromSliceLeaky(std.json.Value, arena, case[0], .{});
        try std.testing.expectEqual(case[1], std.meta.activeTag(classify(value)));
    }
}

/// Writes an error response without using the (possibly exhausted) heap.
fn writeFallbackError(
    io: std.Io,
    transport: *Transport,
    id: ?json_rpc.ID,
    code: json_rpc.JsonRPCMessage.Response.Error.Code,
    message: []const u8,
) Transport.WriteError!void {
    var buffer: [4096]u8 = undefined;
    var fba: std.heap.FixedBufferAllocator = .init(&buffer);
    transport.writeErrorResponse(io, fba.allocator(), id, .{ .code = code, .message = message }, stringify_options) catch |err| switch (err) {
        error.OutOfMemory => log.warn("failed to report an error: the request id is too long", .{}),
        else => |e| return e,
    };
}

fn toolError(arena: std.mem.Allocator, comptime fmt: []const u8, args: anytype) std.mem.Allocator.Error!types.CallToolResult {
    const content = try arena.alloc(types.ContentBlock, 1);
    content[0] = .initText(try std.fmt.allocPrint(arena, fmt, args));
    return .{ .content = content, .isError = true };
}

fn isString(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .pointer => |info| switch (info.size) {
            .slice => info.child == u8,
            .one => switch (@typeInfo(info.child)) {
                .array => |array| array.child == u8,
                else => false,
            },
            else => false,
        },
        else => false,
    };
}

/// Whether a tool result of type `T` is returned as `structuredContent`.
fn hasStructuredOutput(comptime T: type) bool {
    if (T == types.CallToolResult or T == types.ContentBlock or T == void) return false;
    return switch (@typeInfo(T)) {
        .@"struct" => |info| !info.is_tuple,
        else => false,
    };
}

fn toCallToolResult(arena: std.mem.Allocator, result: anytype) std.mem.Allocator.Error!types.CallToolResult {
    const T = @TypeOf(result);
    if (T == types.CallToolResult) return result;
    if (T == void) return .{ .content = &.{} };
    if (T == types.ContentBlock) {
        const content = try arena.alloc(types.ContentBlock, 1);
        content[0] = result;
        return .{ .content = content };
    }
    if (T == []const types.ContentBlock or T == []types.ContentBlock) return .{ .content = result };
    if (comptime isString(T)) {
        const content = try arena.alloc(types.ContentBlock, 1);
        content[0] = .initText(result);
        return .{ .content = content };
    }

    // Serialize everything else as JSON. The serialized JSON is also returned
    // as text content for backwards compatibility.
    const json = try std.json.Stringify.valueAlloc(arena, result, stringify_options);
    const content = try arena.alloc(types.ContentBlock, 1);
    content[0] = .initText(json);
    return .{
        .content = content,
        .structuredContent = if (comptime hasStructuredOutput(T)) .{ .raw = json } else null,
    };
}

fn toGetPromptResult(arena: std.mem.Allocator, result: anytype) std.mem.Allocator.Error!types.GetPromptResult {
    const T = @TypeOf(result);
    if (T == types.GetPromptResult) return result;
    if (T == []const types.PromptMessage or T == []types.PromptMessage) return .{ .messages = result };
    if (comptime isString(T)) {
        const messages = try arena.alloc(types.PromptMessage, 1);
        messages[0] = .{ .role = .user, .content = .initText(result) };
        return .{ .messages = messages };
    }
    @compileError("unsupported prompt result type " ++ @typeName(T));
}

/// Treats missing and `null` params (or arguments) as an empty object.
fn paramsOrEmpty(params: ?std.json.Value) std.json.Value {
    const value = params orelse return .{ .object = .empty };
    return if (value == .null) .{ .object = .empty } else value;
}

/// Extracts `params._meta.progressToken`.
fn extractProgressToken(params: ?std.json.Value) ?types.ProgressToken {
    const p = params orelse return null;
    if (p != .object) return null;
    const meta = p.object.get("_meta") orelse return null;
    if (meta != .object) return null;
    const token = meta.object.get("progressToken") orelse return null;
    return parseId(token);
}

/// Tries to find the request id of an invalid message so that the error
/// response can be associated with it. Messages without a `"method"` are
/// responses whose id belongs to the server's own requests, so no id is
/// recovered for them.
fn recoverId(value: std.json.Value) ?json_rpc.ID {
    if (value != .object) return null;
    if (value.object.get("method") == null) return null;
    return parseId(value.object.get("id") orelse return null);
}

fn parseId(value: std.json.Value) ?json_rpc.ID {
    // `ID.jsonParseFromValue` neither allocates nor reads the options.
    return json_rpc.ID.jsonParseFromValue(undefined, value, .{}) catch null;
}

test recoverId {
    const parse = struct {
        fn parse(arena: std.mem.Allocator, json: []const u8) !std.json.Value {
            return std.json.parseFromSliceLeaky(std.json.Value, arena, json, .{});
        }
    }.parse;
    var arena_allocator: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_allocator.deinit();
    const arena = arena_allocator.allocator();

    try std.testing.expectEqual(json_rpc.ID{ .number = 3 }, recoverId(try parse(arena, "{\"id\":3,\"method\":5}")).?);
    try std.testing.expectEqualStrings("a", recoverId(try parse(arena, "{\"id\":\"a\",\"method\":\"x\"}")).?.string);
    try std.testing.expectEqual(null, recoverId(try parse(arena, "{\"id\":3,\"result\":1,\"error\":{}}")));
    try std.testing.expectEqual(null, recoverId(try parse(arena, "{\"id\":true,\"method\":\"x\"}")));
}

/// Replaces each byte of an invalid UTF-8 sequence with U+FFFD so that `std.json` serializes
/// the text as a string.
fn sanitizeUtf8(arena: std.mem.Allocator, text: []const u8) std.mem.Allocator.Error![]const u8 {
    if (std.unicode.utf8ValidateSlice(text)) return text;
    var result: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < text.len) {
        const len = std.unicode.utf8ByteSequenceLength(text[i]) catch 0;
        if (len != 0 and i + len <= text.len and std.unicode.utf8ValidateSlice(text[i..][0..len])) {
            try result.appendSlice(arena, text[i..][0..len]);
            i += len;
        } else {
            try result.appendSlice(arena, "\u{FFFD}");
            i += 1;
        }
    }
    return result.items;
}

test sanitizeUtf8 {
    var arena_allocator: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_allocator.deinit();
    const arena = arena_allocator.allocator();
    try std.testing.expectEqualStrings("ok", try sanitizeUtf8(arena, "ok"));
    try std.testing.expectEqualStrings("caf\u{FFFD}!\u{FFFD}\u{FFFD}", try sanitizeUtf8(arena, "caf\xe9!\xf0\x9f"));
}

// ----------------------------------------------------------------------------
// Handler function introspection
// ----------------------------------------------------------------------------

fn FnInfo(comptime func: anytype) std.builtin.Type.Fn {
    return switch (@typeInfo(@TypeOf(func))) {
        .@"fn" => |info| info,
        .pointer => |info| switch (@typeInfo(info.child)) {
            .@"fn" => |fn_info| fn_info,
            else => @compileError("expected a function but got " ++ @typeName(@TypeOf(func))),
        },
        else => @compileError("expected a function but got " ++ @typeName(@TypeOf(func))),
    };
}

fn FunctionReturnType(comptime func: anytype) type {
    return FnInfo(func).return_type orelse @compileError("generic return types are not supported");
}

/// Strips the error set of an error union.
fn PayloadType(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .error_union => |info| info.payload,
        else => T,
    };
}

fn ErrorUnionOf(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .error_union => T,
        else => error{}!T,
    };
}

fn toErrorUnion(value: anytype) ErrorUnionOf(@TypeOf(value)) {
    return value;
}

const ParamKind = enum { handler_value, handler_ptr, arena, context, args };

fn paramKind(comptime Handler: type, comptime P: type) ParamKind {
    if (P == Handler) return .handler_value;
    if (P == *Handler or P == *const Handler) return .handler_ptr;
    if (P == std.mem.Allocator) return .arena;
    if (P == *Context) return .context;
    return .args;
}

/// Returns the type of the arguments/params parameter of a definition's
/// `call` function or `void` if there is none.
fn ArgsType(comptime Handler: type, comptime def: anytype) type {
    const info = FnInfo(def.call);
    var Args: type = void;
    var found = false;
    for (info.param_types) |maybe_P| {
        const P = maybe_P orelse @compileError("'" ++ def.name ++ "': generic parameters are not supported");
        if (paramKind(Handler, P) != .args) continue;
        if (found) @compileError("'" ++ def.name ++ "' has more than one arguments parameter");
        Args = P;
        found = true;
    }
    if (schema.findOptionalWithoutDefault(Args)) |field| {
        @compileError("'" ++ def.name ++ "': the optional field `" ++ field ++ "` must have a default value (e.g. `= null`), " ++
            "otherwise parsing fails when the client omits it");
    }
    if (@hasField(@TypeOf(def), "Args") and def.Args != Args) {
        @compileError(std.fmt.comptimePrint("'{s}': `.Args = {}` does not match the arguments parameter type {}", .{ def.name, def.Args, Args }));
    }
    return Args;
}

/// Calls `func` with each parameter resolved by its type. See the module documentation.
fn callInjected(
    handler: anytype,
    ctx: *Context,
    comptime func: anytype,
    args: anytype,
) FunctionReturnType(func) {
    const Handler = @TypeOf(handler.*);
    const info = FnInfo(func);
    var call_args: std.meta.ArgsTuple(@TypeOf(func)) = undefined;
    inline for (info.param_types, 0..) |P, i| {
        call_args[i] = switch (comptime paramKind(Handler, P.?)) {
            .handler_value => handler.*,
            .handler_ptr => handler,
            .arena => ctx.arena,
            .context => ctx,
            .args => args,
        };
    }
    return @call(.auto, func, call_args);
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

const TestHandler = struct {
    calls: u32 = 0,

    const SearchArgs = struct {
        query: []const u8,
        limit: u32 = 10,

        pub const descriptions = .{ .query = "What to search for" };
    };

    const SearchResult = struct {
        matches: []const []const u8,
    };

    fn search(handler: *TestHandler, arena: std.mem.Allocator, args: SearchArgs) !SearchResult {
        handler.calls += 1;
        const matches = try arena.alloc([]const u8, 1);
        matches[0] = try std.fmt.allocPrint(arena, "{s}:{d}", .{ args.query, args.limit });
        return .{ .matches = matches };
    }

    fn echo(args: struct { text: []const u8 }) []const u8 {
        return args.text;
    }

    fn fail(ctx: *Context) !void {
        try ctx.sendProgress(0.5, 1, null);
        return error.FileNotFound;
    }

    fn greet(args: struct { name: []const u8, greeting: ?[]const u8 = null }, arena: std.mem.Allocator) ![]const u8 {
        return std.fmt.allocPrint(arena, "{s}, {s}!", .{ args.greeting orelse "Hello", args.name });
    }

    pub fn @"resources/read"(_: *TestHandler, params: types.ReadResourceRequestParams) !types.ReadResourceResult {
        if (!std.mem.eql(u8, params.uri, "file:///hello.txt")) return error.ResourceNotFound;
        return .{ .contents = &.{.{ .text = .{ .uri = "file:///hello.txt", .text = "hello" } }} };
    }
};

const TestServer = Server(TestHandler, .{
    .name = "test-server",
    .version = "1.2.3",
    .instructions = "Use the tools.",
    .tools = .{
        .{
            .name = "search",
            .description = "Search for things",
            .Args = TestHandler.SearchArgs,
            .annotations = .{ .readOnlyHint = true },
            .call = TestHandler.search,
        },
        .{ .name = "echo", .call = TestHandler.echo },
        .{ .name = "fail", .call = TestHandler.fail },
    },
    .prompts = .{
        .{ .name = "greet", .description = "Greet someone", .call = TestHandler.greet },
    },
});

/// Initializes the connection for tests that do not send `initialize`.
fn testInitialize(connection: *Connection) void {
    connection.markInitialized(.{ .protocolVersion = types.latest_protocol_version, .capabilities = .{}, .clientInfo = .{ .name = "test", .version = "0" } });
}

fn expectExchange(handler: *TestHandler, input: []const u8, expected_output: []const u8) !void {
    try expectServerExchange(TestServer, handler, input, expected_output);
}

fn expectServerExchange(comptime S: type, handler: anytype, input: []const u8, expected_output: []const u8) !void {
    var reader: std.Io.Reader = .fixed(input);
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();

    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var server: S = .init(handler);
    testInitialize(&server.connection);
    try server.run(std.testing.io, std.testing.allocator, &stream.transport);

    try std.testing.expectEqualStrings(expected_output, aw.written());
}

test "initialize" {
    var handler: TestHandler = .{};
    var reader: std.Io.Reader = .fixed(
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}
        \\{"jsonrpc":"2.0","method":"notifications/initialized"}
        \\{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}
        \\
    );
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var server: TestServer = .init(&handler);
    try server.run(std.testing.io, std.testing.allocator, &stream.transport);

    try std.testing.expectEqualStrings(
        \\{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"logging":{},"prompts":{},"resources":{},"tools":{}},"serverInfo":{"name":"test-server","version":"1.2.3"},"instructions":"Use the tools."}}
        \\{"jsonrpc":"2.0","id":2,"error":{"code":-32600,"message":"Server already initialized"}}
        \\
    , aw.written());

    // Unsupported versions are answered with the latest supported one.
    try std.testing.expectEqualStrings("2025-11-25", TestServer.negotiateProtocolVersion("1999-01-01"));
    try std.testing.expectEqualStrings("2024-11-05", TestServer.negotiateProtocolVersion("2024-11-05"));
}

test "tools/list" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":"a","method":"tools/list"}
    ,
        \\{"jsonrpc":"2.0","id":"a","result":{"tools":[{"name":"search","description":"Search for things","inputSchema":{"type":"object","properties":{"query":{"type":"string","description":"What to search for"},"limit":{"type":"integer","minimum":0,"maximum":4294967295}},"required":["query"]},"outputSchema":{"type":"object","properties":{"matches":{"type":"array","items":{"type":"string"}}},"required":["matches"]},"annotations":{"readOnlyHint":true}},{"name":"echo","inputSchema":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}},{"name":"fail","inputSchema":{"type":"object"}}]}}
        \\
    );
}

test "tools/call" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"zig"}}}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"}}}
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{}}}
        \\{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"fail","_meta":{"progressToken":"p"}}}
        \\{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"matches\":[\"zig:10\"]}"}],"structuredContent":{"matches":["zig:10"]}}}
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"hi"}]}}
        \\{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"Invalid arguments for tool 'echo': MissingField"}],"isError":true}}
        \\{"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":"p","progress":0.5,"total":1}}
        \\{"jsonrpc":"2.0","id":4,"result":{"content":[{"type":"text","text":"FileNotFound"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":5,"error":{"code":-32602,"message":"Unknown tool: nope"}}
        \\
    );
    try std.testing.expectEqual(1, handler.calls);
}

test "ignore_unknown_arguments" {
    // The server default rejects unknown arguments, `echo` overrides it.
    const StrictServer = Server(TestHandler, .{
        .name = "strict",
        .version = "0",
        .ignore_unknown_arguments = false,
        .tools = .{
            .{ .name = "search", .call = TestHandler.search },
            .{ .name = "echo", .ignore_unknown_arguments = true, .call = TestHandler.echo },
            .{ .name = "fail", .call = TestHandler.fail },
        },
        .prompts = .{
            .{ .name = "greet", .call = TestHandler.greet },
        },
    });
    var handler: TestHandler = .{};
    try expectServerExchange(StrictServer, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/list"}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search","arguments":{"query":"zig","extra":1}}}
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi","extra":1}}}
        \\{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"search","arguments":{"query":"zig"}}}
        \\{"jsonrpc":"2.0","id":5,"method":"prompts/get","params":{"name":"greet","arguments":{"name":"Zig","extra":"x"}}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"search","inputSchema":{"type":"object","properties":{"query":{"type":"string","description":"What to search for"},"limit":{"type":"integer","minimum":0,"maximum":4294967295}},"required":["query"],"additionalProperties":false},"outputSchema":{"type":"object","properties":{"matches":{"type":"array","items":{"type":"string"}}},"required":["matches"]}},{"name":"echo","inputSchema":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}},{"name":"fail","inputSchema":{"type":"object","additionalProperties":false}}]}}
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Invalid arguments for tool 'search': UnknownField"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"hi"}]}}
        \\{"jsonrpc":"2.0","id":4,"result":{"content":[{"type":"text","text":"{\"matches\":[\"zig:10\"]}"}],"structuredContent":{"matches":["zig:10"]}}}
        \\{"jsonrpc":"2.0","id":5,"error":{"code":-32602,"message":"Invalid arguments for prompt 'greet': UnknownField"}}
        \\
    );
    try std.testing.expectEqual(1, handler.calls);
}

test "prompts" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":1,"method":"prompts/list"}
        \\{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"greet","arguments":{"name":"Zig"}}}
        \\{"jsonrpc":"2.0","id":3,"method":"prompts/get","params":{"name":"greet","arguments":{}}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"prompts":[{"name":"greet","description":"Greet someone","arguments":[{"name":"name","required":true},{"name":"greeting","required":false}]}]}}
        \\{"jsonrpc":"2.0","id":2,"result":{"messages":[{"role":"user","content":{"type":"text","text":"Hello, Zig!"}}]}}
        \\{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"Invalid arguments for prompt 'greet': MissingField"}}
        \\
    );
}

test "protocol level handler" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":1,"method":"resources/read","params":{"uri":"file:///hello.txt"}}
        \\{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"file:///missing.txt"}}
        \\{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"contents":[{"uri":"file:///hello.txt","text":"hello"}]}}
        \\{"jsonrpc":"2.0","id":2,"error":{"code":-32002,"message":"ResourceNotFound"}}
        \\{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"Invalid params: MissingField"}}
        \\
    );
}

test "errors and misc" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":1,"method":"ping"}
        \\{"jsonrpc":"2.0","id":2,"method":"unknown/method"}
        \\{"jsonrpc":"2.0","id":3,"method":"completion/complete","params":{}}
        \\not json
        \\{"jsonrpc":"2.0","id":null,"method":"ping"}
        \\{"jsonrpc":"1.0","id":4,"method":"ping"}
        \\{"jsonrpc":"2.0","method":"some/notification"}
        \\{"jsonrpc":"2.0","id":5,"method":"logging/setLevel","params":{"level":"warning"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{}}
        \\{"jsonrpc":"2.0","id":2,"error":{"code":-32601,"message":"Method not found: unknown/method"}}
        \\{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found: completion/complete"}}
        \\{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}
        \\{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}
        \\{"jsonrpc":"2.0","id":4,"error":{"code":-32600,"message":"Invalid Request"}}
        \\{"jsonrpc":"2.0","id":5,"result":{}}
        \\
    );
}

test "results that cannot be represented in JSON" {
    const Handler = struct {
        fn ratio() struct { ratio: f64 } {
            return .{ .ratio = std.math.inf(f64) };
        }
        fn latin1() []const u8 {
            return "caf\xe9";
        }
        fn progress(ctx: *Context) !void {
            try ctx.sendProgress(1, std.math.nan(f64), null);
        }
        pub fn @"resources/read"() types.ReadResourceResult {
            return .{ .contents = &.{.{ .text = .{ .uri = "file:///a", .text = "caf\xe9" } }} };
        }
    };
    const S = Server(Handler, .{
        .name = "s",
        .version = "0",
        .tools = .{
            .{ .name = "ratio", .call = Handler.ratio },
            .{ .name = "latin1", .call = Handler.latin1 },
            .{ .name = "progress", .call = Handler.progress },
        },
    });
    var handler: Handler = .{};
    try expectServerExchange(S, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ratio"}}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"latin1"}}
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"progress","_meta":{"progressToken":1}}}
        \\{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"file:///a"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"Invalid tool result: contains a non-finite number (inf or nan), which cannot be represented in JSON"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Invalid tool result: contains a string that is not valid UTF-8"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"NonFiniteNumber"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":4,"error":{"code":-32603,"message":"Invalid result: contains a string that is not valid UTF-8"}}
        \\
    );
}

test "error handling" {
    const Handler = struct {
        levels_set: u32 = 0,

        fn latin1Error(ctx: *Context) !void {
            return ctx.fail(error.FileNotFound, "cannot open caf\xe9", .{});
        }
        fn staleMessage(ctx: *Context) !void {
            fallback(ctx) catch {};
            return error.AccessDenied;
        }
        fn fallback(ctx: *Context) !void {
            return ctx.fail(error.FileNotFound, "x missing", .{});
        }
        fn huge() error{OutOfMemory}![]const u8 {
            return error.OutOfMemory;
        }
        fn debugLog(ctx: *Context) !void {
            try ctx.log(.debug, null, "hidden");
            try ctx.log(.@"error", null, "shown");
        }
        pub fn @"logging/setLevel"(handler: *@This()) types.EmptyResult {
            handler.levels_set += 1;
            return .{};
        }
    };
    const S = Server(Handler, .{
        .name = "s",
        .version = "0",
        .tools = .{
            .{ .name = "latin1Error", .call = Handler.latin1Error },
            .{ .name = "staleMessage", .call = Handler.staleMessage },
            .{ .name = "huge", .call = Handler.huge },
            .{ .name = "debugLog", .call = Handler.debugLog },
        },
    });

    var handler: Handler = .{};
    try expectServerExchange(S, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"latin1Error"}}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"staleMessage"}}
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"huge"}}
        \\{"jsonrpc":"2.0","id":4,"method":"logging/setLevel","params":{"level":"warning"}}
        \\{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"debugLog"}}
        \\{"jsonrpc":"2.0","id":6,"result":{},"error":{"code":1,"message":"x"}}
        \\
    , "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"cannot open caf\u{FFFD}\"}],\"isError\":true}}\n" ++
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"AccessDenied"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"OutOfMemory"}}
        \\{"jsonrpc":"2.0","id":4,"result":{}}
        \\{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"error","data":"shown"}}
        \\{"jsonrpc":"2.0","id":5,"result":{"content":[]}}
        \\{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}
        \\
    );
    try std.testing.expectEqual(1, handler.levels_set);
}

test "message too long" {
    var handler: TestHandler = .{};
    var reader: std.Io.Reader = .fixed(
        \\{"jsonrpc":"2.0","id":1,"method":"ping","params":{"padding":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}
        \\{"jsonrpc":"2.0","id":2,"method":"ping"}
        \\
    );
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();

    var stream: Transport.Stream = .init(&reader, &aw.writer);
    stream.max_message_len = 64;
    var server: TestServer = .init(&handler);
    try server.run(std.testing.io, std.testing.allocator, &stream.transport);

    try std.testing.expectEqualStrings(
        \\{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Message too long"}}
        \\{"jsonrpc":"2.0","id":2,"result":{}}
        \\
    , aw.written());
}

test "null params are treated as missing" {
    var handler: TestHandler = .{};
    try expectExchange(&handler,
        \\{"jsonrpc":"2.0","id":1,"method":"ping","params":null}
        \\{"jsonrpc":"2.0","id":2,"method":"prompts/list","params":null}
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"fail","arguments":null}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{}}
        \\{"jsonrpc":"2.0","id":2,"result":{"prompts":[{"name":"greet","description":"Greet someone","arguments":[{"name":"name","required":true},{"name":"greeting","required":false}]}]}}
        \\{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"FileNotFound"}],"isError":true}}
        \\
    );
}

test "out of memory never answers notifications or responses" {
    const messages = [_][]const u8{
        \\{"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":1,"progress":0.5}}
        ,
        \\{"jsonrpc":"2.0","id":7,"result":{"content":[]}}
        ,
    };
    // The only reply allowed is the one for a message that could not be
    // parsed at all, where the kind of message is unknown.
    const unknown_reply =
        \\{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"OutOfMemory"}}
        \\
    ;
    for (messages) |message| {
        var induced_failures: usize = 0;
        var completed = false;
        var fail_index: usize = 0;
        while (fail_index < 1024) : (fail_index += 1) {
            var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
            var reader: std.Io.Reader = .fixed("");
            var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
            defer aw.deinit();
            var stream: Transport.Stream = .init(&reader, &aw.writer);
            var handler: TestHandler = .{};
            var server: TestServer = .init(&handler);
            try server.handleMessage(std.testing.io, failing.allocator(), &stream.transport, message);
            if (aw.written().len != 0) try std.testing.expectEqualStrings(unknown_reply, aw.written());
            if (!failing.has_induced_failure) {
                // Without a failure, the message must not be answered at all.
                try std.testing.expectEqualStrings("", aw.written());
                completed = true;
                break;
            }
            induced_failures += 1;
        }
        try std.testing.expect(induced_failures > 0);
        try std.testing.expect(completed);
    }
}

test "checkJson skips custom serialization unless it serializes its payload" {
    const Opaque = union(enum) {
        bytes: []const u8,
        pub fn jsonStringify(_: @This(), stream: anytype) !void {
            try stream.write("base64...");
        }
    };
    const Transparent = union(enum) {
        bytes: []const u8,
        pub const json_check_payload = {};
        pub fn jsonStringify(self: @This(), stream: anytype) !void {
            try stream.write(self.bytes);
        }
    };
    try checkJson(Opaque{ .bytes = "\xff" });
    try std.testing.expectError(error.InvalidUtf8, checkJson(Transparent{ .bytes = "\xff" }));
}

test "deeply nested and raw results are rejected instead of crashing" {
    const Handler = struct {
        fn deep(arena: std.mem.Allocator) !types.CallToolResult {
            const text = @as([300]u8, @splat('[')) ++ @as([300]u8, @splat(']'));
            const value = try std.json.parseFromSliceLeaky(std.json.Value, arena, &text, .{});
            return .{ .content = &.{}, .structuredContent = .{ .value = value } };
        }
        fn shallow(arena: std.mem.Allocator) !types.CallToolResult {
            const text = @as([150]u8, @splat('[')) ++ @as([150]u8, @splat(']'));
            const value = try std.json.parseFromSliceLeaky(std.json.Value, arena, &text, .{});
            return .{ .content = &.{}, .structuredContent = .{ .value = value } };
        }
        fn rawNewline() types.CallToolResult {
            return .{ .content = &.{}, .structuredContent = .{ .raw = "{\n}" } };
        }
    };
    const S = Server(Handler, .{
        .name = "s",
        .version = "0",
        .tools = .{
            .{ .name = "deep", .call = Handler.deep },
            .{ .name = "shallow", .call = Handler.shallow },
            .{ .name = "rawNewline", .call = Handler.rawNewline },
        },
    });
    var handler: Handler = .{};
    try expectServerExchange(S, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"deep"}}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"rawNewline"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"Invalid tool result: is nested more than 200 levels deep"}],"isError":true}}
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Invalid tool result: contains raw JSON with a newline character"}],"isError":true}}
        \\
    );

    // Values within the limit are still sent.
    var reader: std.Io.Reader = .fixed(
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"shallow"}}
        \\
    );
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var server: S = .init(&handler);
    testInitialize(&server.connection);
    try server.run(std.testing.io, std.testing.allocator, &stream.transport);
    try std.testing.expect(std.mem.startsWith(u8, aw.written(), "{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"content\":[],\"structuredContent\":[[[["));
}

test "requests before initialize are rejected" {
    var handler: TestHandler = .{};
    var reader: std.Io.Reader = .fixed(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/list"}
        \\{"jsonrpc":"2.0","id":2,"method":"ping"}
        \\{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}
        \\{"jsonrpc":"2.0","id":4,"method":"prompts/list"}
        \\
    );
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var server: TestServer = .init(&handler);
    try server.run(std.testing.io, std.testing.allocator, &stream.transport);

    var lines = std.mem.splitScalar(u8, aw.written(), '\n');
    try std.testing.expectEqualStrings(
        \\{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Server not initialized"}}
    , lines.next().?);
    try std.testing.expectEqualStrings(
        \\{"jsonrpc":"2.0","id":2,"result":{}}
    , lines.next().?);
    try std.testing.expect(std.mem.startsWith(u8, lines.next().?, "{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"protocolVersion\""));
    try std.testing.expect(std.mem.startsWith(u8, lines.next().?, "{\"jsonrpc\":\"2.0\",\"id\":4,\"result\":{\"prompts\""));
}

test "Context.request needs concurrency" {
    const Handler = struct {
        fn sample(ctx: *Context) ![]const u8 {
            _ = try ctx.request("roots/list", {});
            return "unreachable";
        }
    };
    const S = Server(Handler, .{ .name = "s", .version = "0", .tools = .{.{ .name = "sample", .call = Handler.sample }} });
    var handler: Handler = .{};
    try expectServerExchange(S, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"RequestsUnavailable"}],"isError":true}}
        \\
    );
}

const ConcurrentHandler = struct {
    /// Releases the `wait` tool.
    release: std.Io.Event = .unset,
    /// Set when `wait` started waiting.
    started: std.Io.Event = .unset,
    /// Set when `wait` observed its cancelation.
    canceled: std.atomic.Value(bool) = .init(false),
    /// Responses to requests the handler sent itself.
    own_responses: std.atomic.Value(u32) = .init(0),

    pub fn onResponse(handler: *ConcurrentHandler, response: json_rpc.JsonRPCMessage.Response) void {
        _ = response;
        _ = handler.own_responses.fetchAdd(1, .acq_rel);
    }

    fn wait(handler: *ConcurrentHandler, ctx: *Context) ![]const u8 {
        handler.started.set(ctx.io);
        handler.release.wait(ctx.io) catch |err| {
            handler.canceled.store(true, .release);
            return err;
        };
        return "released";
    }

    fn sample(ctx: *Context) ![]const u8 {
        const result = ctx.request("sampling/createMessage", .{
            .messages = &.{.{ .role = .user, .content = .initText("hi") }},
            .maxTokens = 10,
        }) catch |err| switch (err) {
            error.RequestFailed => return ctx.fail(err, "client error: {s}", .{ctx.response_error.?.message}),
            else => |e| return e,
        };
        return switch (result.content) {
            .text => |text| text.text,
            else => "not text",
        };
    }
};

const ConcurrentServer = Server(ConcurrentHandler, .{
    .name = "c",
    .version = "0",
    .concurrency = .concurrent,
    .max_concurrent_requests = 2,
    .shutdown_timeout_ms = 100,
    .tools = .{
        .{ .name = "wait", .call = ConcurrentHandler.wait },
        .{ .name = "sample", .call = ConcurrentHandler.sample },
    },
});

/// Runs a `ConcurrentServer` in its own task and talks to it like a client.
const TestClient = struct {
    incoming: [16][]u8 = undefined,
    outgoing: [16][]u8 = undefined,
    channel: Transport.Channel = undefined,
    handler: ConcurrentHandler = .{},
    server: ConcurrentServer = undefined,
    run: std.Io.Future(@typeInfo(@TypeOf(ConcurrentServer.run)).@"fn".return_type.?) = undefined,

    const io = std.testing.io;

    fn start(client: *TestClient, capabilities: []const u8) !void {
        client.channel = .init(std.testing.allocator, &client.incoming, &client.outgoing);
        client.server = .init(&client.handler);
        client.run = try io.concurrent(ConcurrentServer.run, .{ &client.server, io, std.testing.allocator, &client.channel.transport });
        const initialize = try std.fmt.allocPrint(std.testing.allocator,
            \\{{"jsonrpc":"2.0","id":0,"method":"initialize","params":{{"protocolVersion":"2025-11-25","capabilities":{s},"clientInfo":{{"name":"c","version":"0"}}}}}}
        , .{capabilities});
        defer std.testing.allocator.free(initialize);
        try client.send(initialize);
        const response = try client.channel.receive(io);
        defer std.testing.allocator.free(response);
        try std.testing.expect(std.mem.startsWith(u8, response, "{\"jsonrpc\":\"2.0\",\"id\":0,\"result\""));
    }

    fn send(client: *TestClient, message: []const u8) !void {
        try client.channel.send(io, message);
    }

    fn expect(client: *TestClient, expected: []const u8) !void {
        const message = try client.channel.receive(io);
        defer std.testing.allocator.free(message);
        try std.testing.expectEqualStrings(expected, message);
    }

    /// Closes the input and waits for the server to finish.
    fn stop(client: *TestClient) !void {
        client.channel.close(io);
        try client.run.await(io);
        client.channel.deinit(io);
    }
};

test "concurrent: slow requests do not block others" {
    var client: TestClient = .{};
    try client.start("{}");
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait"}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":2,"method":"tools/list"}
    );
    // Answered while `wait` is still running.
    const list = try client.channel.receive(TestClient.io);
    defer std.testing.allocator.free(list);
    try std.testing.expect(std.mem.startsWith(u8, list, "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"tools\""));

    client.handler.release.set(TestClient.io);
    try client.expect(
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"released"}]}}
    );
    try client.stop();
}

test "concurrent: notifications/cancelled cancels the handler" {
    var client: TestClient = .{};
    try client.start("{}");
    try client.send(
        \\{"jsonrpc":"2.0","id":"x","method":"tools/call","params":{"name":"wait"}}
    );
    // A request canceled before its handler runs never reaches `wait`, so
    // cancel only once the handler is waiting.
    try client.handler.started.wait(TestClient.io);
    try client.send(
        \\{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"x"}}
    );
    // The canceled request is not answered: the next message is the ping response.
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"ping"}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":1,"result":{}}
    );
    // The cancelation reaches the handler asynchronously; wait for it (up
    // to 2 s), then release the handler so that a broken cancelation fails
    // the check below instead of hanging.
    for (0..200) |_| {
        if (client.handler.canceled.load(.acquire)) break;
        try TestClient.io.sleep(.fromMilliseconds(10), .awake);
    }
    client.handler.release.set(TestClient.io);
    try client.stop();
    try std.testing.expect(client.handler.canceled.load(.acquire));
}

test "concurrent: limits, duplicate ids and shutdown with requests in flight" {
    var client: TestClient = .{};
    try client.start("{}");
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait"}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"A request with this id is already in progress"}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"wait"}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"wait"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":3,"error":{"code":-32000,"message":"Too many concurrent requests"}}
    );
    // Closing the input waits for the requests in flight.
    client.handler.release.set(TestClient.io);
    try client.stop();
}

test "concurrent: Context.request" {
    var client: TestClient = .{};
    try client.start("{\"sampling\":{}}");

    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":"blitzmcp-1","method":"sampling/createMessage","params":{"messages":[{"role":"user","content":{"type":"text","text":"hi"}}],"maxTokens":10}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":"blitzmcp-1","result":{"role":"assistant","content":{"type":"text","text":"hello"},"model":"m"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"hello"}]}}
    );

    // The client responds with an error.
    try client.send(
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sample"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":"blitzmcp-2","method":"sampling/createMessage","params":{"messages":[{"role":"user","content":{"type":"text","text":"hi"}}],"maxTokens":10}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":"blitzmcp-2","error":{"code":-1,"message":"user rejected"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"client error: user rejected"}],"isError":true}}
    );

    // The client goes away while the server waits for a response.
    try client.send(
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sample"}}
    );
    const request = try client.channel.receive(TestClient.io);
    std.testing.allocator.free(request);
    client.channel.close(TestClient.io);
    try client.expect(
        \\{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"ConnectionClosed"}],"isError":true}}
    );
    try client.stop();
}

test "concurrent: Context.request checks client capabilities and forwards cancelation" {
    {
        var client: TestClient = .{};
        try client.start("{}");
        try client.send(
            \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
        );
        try client.expect(
            \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"CapabilityMissing"}],"isError":true}}
        );
        try client.stop();
    }
    {
        var client: TestClient = .{};
        try client.start("{\"sampling\":{}}");
        try client.send(
            \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
        );
        const request = try client.channel.receive(TestClient.io);
        std.testing.allocator.free(request);
        // Canceling the tool call cancels the request to the client.
        try client.send(
            \\{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}
        );
        try client.expect(
            \\{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"blitzmcp-1","reason":"The request was canceled by the server"}}
        );
        try client.stop();
    }
}

test "concurrent: ids can be reused as soon as the response arrived" {
    var client: TestClient = .{};
    try client.start("{}");
    client.handler.release.set(TestClient.io);
    for (0..20) |_| {
        try client.send(
            \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait"}}
        );
        try client.expect(
            \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"released"}]}}
        );
        // Unregistered before the response was written.
        const connection = &client.server.connection;
        connection.mutex.lockUncancelable(TestClient.io);
        defer connection.mutex.unlock(TestClient.io);
        try std.testing.expectEqual(0, connection.in_flight.count());
    }
    try client.stop();
}

test "concurrent: responses to the handler's own requests are not taken by Context.request" {
    var client: TestClient = .{};
    try client.start("{\"sampling\":{}}");
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
    );
    const request = try client.channel.receive(TestClient.io);
    std.testing.allocator.free(request);
    // A response with a numeric id belongs to the handler (`onResponse`).
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"result":{}}
    );
    try client.send(
        \\{"jsonrpc":"2.0","id":"blitzmcp-1","result":{"role":"assistant","content":{"type":"text","text":"hello"},"model":"m"}}
    );
    try client.expect(
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"hello"}]}}
    );
    try client.stop();
    try std.testing.expectEqual(1, client.handler.own_responses.load(.acquire));
}

test "run can be called again for another session" {
    var handler: TestHandler = .{};
    var server: TestServer = .init(&handler);
    for (0..2) |_| {
        var reader: std.Io.Reader = .fixed(
            \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}
            \\{"jsonrpc":"2.0","id":2,"method":"logging/setLevel","params":{"level":"error"}}
            \\
        );
        var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer aw.deinit();
        var stream: Transport.Stream = .init(&reader, &aw.writer);
        try server.run(std.testing.io, std.testing.allocator, &stream.transport);
        try std.testing.expect(std.mem.startsWith(u8, aw.written(), "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\""));
        // The log level does not carry over either.
        try std.testing.expectEqual(null, server.connection.logLevel());
    }
}

test "concurrent: requests still running after the input ends are canceled" {
    var client: TestClient = .{};
    try client.start("{}");
    try client.send(
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait"}}
    );
    // `wait` is never released: closing the input must still let `run` return
    // (after `shutdown_timeout_ms`) by canceling it.
    try client.handler.started.wait(TestClient.io);
    try client.stop();
    try std.testing.expect(client.handler.canceled.load(.acquire));
}

test "concurrent: without concurrency, requests are handled serially" {
    var single_threaded: std.Io.Threaded = .init_single_threaded;
    const io = single_threaded.io();
    var handler: ConcurrentHandler = .{};
    var reader: std.Io.Reader = .fixed(
        \\{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{"sampling":{}},"clientInfo":{"name":"c","version":"0"}}}
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sample"}}
        \\
    );
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var server: ConcurrentServer = .init(&handler);
    try server.run(io, std.testing.allocator, &stream.transport);

    // `ctx.request` fails instead of deadlocking.
    var lines = std.mem.splitScalar(u8, aw.written(), '\n');
    _ = lines.next(); // initialize
    try std.testing.expectEqualStrings(
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"RequestsUnavailable"}],"isError":true}}
    , lines.next().?);
}

test "error.Canceled from a handler is answered unless the client canceled" {
    const Handler = struct {
        fn cancel() !void {
            return error.Canceled;
        }
    };
    const S = Server(Handler, .{ .name = "s", .version = "0", .tools = .{.{ .name = "cancel", .call = Handler.cancel }} });
    var handler: Handler = .{};
    try expectServerExchange(S, &handler,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"cancel"}}
        \\
    ,
        \\{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"Canceled"}],"isError":true}}
        \\
    );
}

// ----------------------------------------------------------------------------
// Fuzz tests
//
// `zig build test` only runs the corpus. Use `zig build test --fuzz=<n>` to
// fuzz. Note that `--fuzz` exits with code 0 even when it finds a failure; the
// failing input is saved to `.zig-cache/f/crash`.
// ----------------------------------------------------------------------------

/// Encodes `bytes` like `std.testing.Smith.slice` reads them: a 4-byte
/// little-endian length followed by the bytes.
pub fn smithSlice(comptime bytes: []const u8) []const u8 {
    const len: u32 = bytes.len;
    return &[4]u8{ @truncate(len), @truncate(len >> 8), @truncate(len >> 16), @truncate(len >> 24) } ++ bytes;
}

/// Encodes an unsigned integer (or bool) like `std.testing.Smith.value` and
/// `valueRangeAtMost` read them: 8 little-endian bytes.
pub fn smithInt(comptime value: u64) []const u8 {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, value, .little);
    const final = bytes;
    return &final;
}

const FuzzHandler = struct {
    counter: i64 = 0,

    fn echo(args: struct { text: []const u8 }) []const u8 {
        return args.text;
    }
    /// Passes untrusted, arbitrarily nested JSON through to the result.
    fn echoJson(args: struct { value: std.json.Value }) types.CallToolResult {
        return .{ .content = &.{}, .structuredContent = .{ .value = args.value } };
    }
    fn add(handler: *FuzzHandler, ctx: *Context, args: struct { by: i64 = 1 }) !struct { value: i64 } {
        handler.counter = std.math.add(i64, handler.counter, args.by) catch
            return ctx.fail(error.Overflow, "overflow", .{});
        return .{ .value = handler.counter };
    }
    fn progress(ctx: *Context, args: struct { steps: u8 = 1, total: ?f64 = null, message: ?[]const u8 = null }) !void {
        for (0..@min(args.steps, 8)) |i| try ctx.sendProgress(@floatFromInt(i), args.total, args.message);
        try ctx.logf(.info, "{d} steps", .{args.steps});
    }
    fn fail(ctx: *Context, args: struct { message: []const u8 }) !void {
        return ctx.fail(error.Failed, "{s}", .{args.message});
    }
    fn greet(args: struct { name: []const u8, greeting: ?[]const u8 = null }) []const u8 {
        _ = args.greeting;
        return args.name;
    }

    pub fn @"resources/read"(params: types.ReadResourceRequestParams) !types.ReadResourceResult {
        if (!std.mem.eql(u8, params.uri, "file:///a")) return error.ResourceNotFound;
        return .{ .contents = &.{.{ .text = .{ .uri = "file:///a", .text = "a" } }} };
    }
    pub fn @"notifications/cancelled"(params: types.CancelledNotificationParams) void {
        _ = params;
    }
    pub fn onResponse(response: json_rpc.JsonRPCMessage.Response) void {
        _ = response;
    }
};

const FuzzServer = Server(FuzzHandler, .{
    .name = "fuzz",
    .version = "0",
    .tools = .{
        .{ .name = "echo", .call = FuzzHandler.echo },
        .{ .name = "echoJson", .call = FuzzHandler.echoJson },
        .{ .name = "add", .call = FuzzHandler.add },
        .{ .name = "progress", .call = FuzzHandler.progress },
        .{ .name = "fail", .call = FuzzHandler.fail },
    },
    .prompts = .{
        .{ .name = "greet", .call = FuzzHandler.greet },
    },
});

/// Each entry is one input: newline-separated messages sent to the same server.
const fuzz_message_corpus = [_][]const u8{
    smithSlice(
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}
        \\{"jsonrpc":"2.0","method":"notifications/initialized"}
        \\{"jsonrpc":"2.0","id":"a","method":"ping"}
        \\{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":"x"}}
    ),
    smithSlice(
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"text":"h\u00e9 \ud800"}}}
        \\{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echoJson","arguments":{"value":[[[{"a":[1.5,-2,"x",null,true]}]]]}}}
    ),
    smithSlice(
        \\{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"add","arguments":{"by":9223372036854775807}}}
        \\{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"add","arguments":{"by":1}}}
    ),
    smithSlice(
        \\{"jsonrpc":"2.0","id":7,"method":"logging/setLevel","params":{"level":"warning"}}
        \\{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"progress","arguments":{"steps":3,"total":1e308,"message":"m"},"_meta":{"progressToken":"t"}}}
        \\{"jsonrpc":"2.0","id":9,"method":"logging/setLevel","params":{"level":"debug"}}
        \\{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"progress","arguments":{"steps":1}}}
    ),
    smithSlice(
        \\{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"fail","arguments":{"message":"oops"}}}
        \\{"jsonrpc":"2.0","id":12,"method":"prompts/get","params":{"name":"greet","arguments":{"name":"Zig"}}}
        \\{"jsonrpc":"2.0","id":13,"method":"prompts/list"}
        \\{"jsonrpc":"2.0","id":14,"method":"resources/read","params":{"uri":"file:///a"}}
    ),
    smithSlice(
        \\{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":3,"reason":"r"}}
        \\{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":[]}}
        \\{"jsonrpc":"2.0","id":15,"result":{"roots":[]}}
        \\{"jsonrpc":"2.0","id":16,"error":{"code":-32601,"message":"no"}}
        \\{"jsonrpc":"2.0","id":17,"result":{},"error":{"code":1,"message":"x"}}
    ),
    smithSlice(
        \\[{"jsonrpc":"2.0","id":18,"method":"ping"}]
        \\{"jsonrpc":"2.0","id":null,"method":"ping","params":null}
        \\{"jsonrpc":"1.0","id":19,"method":"ping"}
        \\{"jsonrpc":"2.0","id":1.5,"method":"ping"}
        \\not json
    ),
};

test "fuzz handleMessage" {
    try std.testing.fuzz({}, fuzzHandleMessage, .{ .corpus = &fuzz_message_corpus });
}

fn fuzzHandleMessage(_: void, smith: *std.testing.Smith) !void {
    const gpa = std.testing.allocator;
    var buffer: [4096]u8 = undefined;
    const input = buffer[0..smith.slice(&buffer)];

    var reader: std.Io.Reader = .fixed("");
    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();
    var stream: Transport.Stream = .init(&reader, &aw.writer);
    var handler: FuzzHandler = .{};
    var server: FuzzServer = .init(&handler);
    // Most inputs start initialized; the others also fuzz the lifecycle checks.
    if (!smith.value(bool)) testInitialize(&server.connection);

    // Several messages for the same server, so that sequences (e.g.
    // `logging/setLevel` followed by a tool call) are fuzzed too.
    var messages = std.mem.splitScalar(u8, input, '\n');
    while (messages.next()) |message| {
        const start = aw.written().len;
        try server.handleMessage(std.testing.io, gpa, &stream.transport, message);
        try checkFuzzOutput(message, aw.written()[start..]);
    }
}

/// Checks the output for one message against what the reply must look like,
/// which is determined independently of the server.
fn checkFuzzOutput(message: []const u8, output: []const u8) !void {
    const gpa = std.testing.allocator;
    var arena_allocator: std.heap.ArenaAllocator = .init(gpa);
    defer arena_allocator.deinit();
    const arena = arena_allocator.allocator();

    const Expected = union(enum) {
        response_to: json_rpc.ID,
        /// An error response with this id (`null` if the id cannot be determined).
        error_response: ?json_rpc.ID,
        nothing,
    };
    const expected: Expected = if (std.json.parseFromSliceLeaky(
        json_rpc.JsonRPCMessage,
        arena,
        message,
        .{ .ignore_unknown_fields = true },
    )) |parsed| switch (parsed) {
        .request => |request| .{ .response_to = request.id },
        .notification, .response => .nothing,
    } else |_| .{ .error_response = expectedErrorId(arena, message) };

    if (output.len != 0) try std.testing.expectEqual('\n', output[output.len - 1]);

    var responses: usize = 0;
    var lines = std.mem.splitScalar(u8, output, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        // Every line is a complete JSON-RPC message, and never a request.
        const reply = std.json.parseFromSliceLeaky(json_rpc.JsonRPCMessage, arena, line, .{}) catch |err| {
            std.debug.print("invalid output line: {s}\n", .{line});
            return err;
        };
        switch (reply) {
            .request => return error.TestUnexpectedRequest,
            .notification => {},
            .response => |response| {
                responses += 1;
                switch (expected) {
                    .response_to => |id| try std.testing.expect(response.id != null and response.id.?.eql(id)),
                    .error_response => |id| {
                        try std.testing.expect(response.result_or_error == .@"error");
                        if (id) |expected_id| {
                            try std.testing.expect(response.id != null and response.id.?.eql(expected_id));
                        } else {
                            try std.testing.expectEqual(null, response.id);
                        }
                    },
                    .nothing => {},
                }
            },
        }
    }
    try std.testing.expectEqual(@as(usize, if (expected == .nothing) 0 else 1), responses);
}

/// The id an error response to an invalid message must carry: the id of an
/// object with a `"method"` (a request) if it is a string or integer, `null`
/// otherwise. Responses' ids belong to the server's own requests.
fn expectedErrorId(arena: std.mem.Allocator, message: []const u8) ?json_rpc.ID {
    const value = std.json.parseFromSliceLeaky(std.json.Value, arena, message, .{}) catch return null;
    if (value != .object or value.object.get("method") == null) return null;
    return switch (value.object.get("id") orelse return null) {
        .integer => |number| .{ .number = number },
        .string => |string| .{ .string = string },
        else => null,
    };
}

test "fuzz checkJson" {
    try std.testing.fuzz({}, fuzzCheckJson, .{ .corpus = &fuzz_value_corpus });
}

/// Encodings of `fuzzValue` inputs, see its generator for the format.
const fuzz_value_corpus = [_][]const u8{
    // Nested deeper than `max_value_depth`: rejected.
    corpusChain(corpusNull(), 250, true),
    // Deep, but within the limit: serialized.
    corpusChain(corpusString("ok"), 150, false),
    corpusFloat(0x7ff8000000000000), // nan
    smithInt(6) ++ smithInt(2) ++ corpusNull() ++ corpusFloat(0x7ff0000000000000), // [null, inf]
    corpusString("\xff"),
    smithInt(9) ++ smithInt(1) ++ smithSlice("\xfe") ++ corpusNull(), // {"\xfe": null}
    smithInt(6) ++ smithInt(3) ++ corpusNull() ++ corpusFloat(@bitCast(@as(f64, 1.5))) ++ corpusString("h\xc3\xa9"),
};

fn corpusNull() []const u8 {
    return smithInt(0);
}
fn corpusFloat(comptime bits: u64) []const u8 {
    return smithInt(3) ++ smithInt(bits);
}
fn corpusString(comptime bytes: []const u8) []const u8 {
    return smithInt(4) ++ smithSlice(bytes);
}
/// `levels` nested arrays (or objects) around `inner`.
fn corpusChain(comptime inner: []const u8, comptime levels: u16, comptime arrays: bool) []const u8 {
    @setEvalBranchQuota(10_000);
    var result: []const u8 = smithInt(10) ++ inner ++ smithInt(levels);
    for (0..levels) |_| result = result ++ smithInt(@intFromBool(arrays));
    return result;
}

/// Generates random values, including deep nesting, non-finite floats and
/// invalid UTF-8. Whenever `checkJson` accepts a value, serializing it inside
/// a complete response must succeed and produce single-line JSON; whenever it
/// rejects one, an independent walk must find a reason.
fn fuzzCheckJson(_: void, smith: *std.testing.Smith) !void {
    var arena_allocator: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_allocator.deinit();
    const arena = arena_allocator.allocator();

    // Bounds the number of generated values (including nesting levels) per run.
    var budget: usize = 1024;
    const value = try fuzzValue(smith, arena, &budget);

    const result: types.CallToolResult = .{
        .content = &.{.initText("x")},
        .structuredContent = .{ .value = value },
    };
    var facts: ValueFacts = .{};
    valueFacts(value, 0, &facts);
    checkJson(result) catch |err| {
        switch (err) {
            error.NonFiniteNumber => try std.testing.expect(facts.non_finite),
            error.InvalidUtf8 => try std.testing.expect(facts.invalid_utf8),
            // The result struct around the value adds one level.
            error.TooDeeplyNested => try std.testing.expect(facts.depth + 1 > max_value_depth),
            error.NewlineInRawJson => return error.TestUnexpectedResult, // no raw JSON is generated
        }
        return;
    };
    try std.testing.expect(!facts.non_finite and !facts.invalid_utf8 and facts.depth + 1 <= max_value_depth);

    const response: json_rpc.TypedJsonRPCResponse(types.CallToolResult) = .{
        .id = .{ .number = 1 },
        .result_or_error = .{ .result = result },
    };
    const json = try std.json.Stringify.valueAlloc(arena, response, stringify_options);
    try std.testing.expectEqual(null, std.mem.findScalar(u8, json, '\n'));
    try std.testing.expect(try std.json.validate(arena, json));
}

const ValueFacts = struct {
    /// Maximum number of nested arrays and objects.
    depth: usize = 0,
    non_finite: bool = false,
    invalid_utf8: bool = false,
};

fn valueFacts(value: std.json.Value, depth: usize, facts: *ValueFacts) void {
    facts.depth = @max(facts.depth, depth);
    switch (value) {
        .float => |float| facts.non_finite = facts.non_finite or !std.math.isFinite(float),
        .string, .number_string => |string| facts.invalid_utf8 = facts.invalid_utf8 or !std.unicode.utf8ValidateSlice(string),
        .array => |array| {
            facts.depth = @max(facts.depth, depth + 1);
            for (array.items) |item| valueFacts(item, depth + 1, facts);
        },
        .object => |object| {
            facts.depth = @max(facts.depth, depth + 1);
            for (object.keys(), object.values()) |key, item| {
                facts.invalid_utf8 = facts.invalid_utf8 or !std.unicode.utf8ValidateSlice(key);
                valueFacts(item, depth + 1, facts);
            }
        },
        .null, .bool, .integer => {},
    }
}

/// Input format (as read from `std.testing.Smith`): a kind (`u8`, 0-10),
/// followed by the kind's data, e.g. 8 bytes of float bits for kind 3 or a
/// count and that many values for arrays (6-8) and objects (9).
fn fuzzValue(smith: *std.testing.Smith, arena: std.mem.Allocator, budget: *usize) !std.json.Value {
    if (budget.* == 0) return .null;
    budget.* -= 1;
    return switch (smith.valueRangeAtMost(u8, 0, 10)) {
        0 => .null,
        1 => .{ .bool = smith.value(bool) },
        2 => .{ .integer = smith.value(i64) },
        // Any bit pattern, including inf and nan.
        3 => .{ .float = @bitCast(smith.value(u64)) },
        4, 5 => blk: {
            const buffer = try arena.alloc(u8, 16);
            break :blk .{ .string = buffer[0..smith.slice(buffer)] };
        },
        // Arrays are more likely, so that deep nesting is reached.
        6, 7, 8 => blk: {
            var array: std.json.Array = .init(arena);
            for (0..smith.valueRangeAtMost(u8, 0, 3)) |_| try array.append(try fuzzValue(smith, arena, budget));
            break :blk .{ .array = array };
        },
        // A chain of nested arrays and objects around the limits of `checkJson`
        // and `std.json`.
        10 => blk: {
            var value = try fuzzValue(smith, arena, budget);
            const levels = @min(smith.valueRangeAtMost(u16, 0, 400), budget.*);
            budget.* -= levels;
            for (0..levels) |_| {
                if (smith.value(bool)) {
                    var array: std.json.Array = .init(arena);
                    try array.append(value);
                    value = .{ .array = array };
                } else {
                    var object: std.json.ObjectMap = .empty;
                    try object.put(arena, "k", value);
                    value = .{ .object = object };
                }
            }
            break :blk value;
        },
        else => blk: {
            var object: std.json.ObjectMap = .empty;
            for (0..smith.valueRangeAtMost(u8, 0, 3)) |_| {
                const key = try arena.alloc(u8, 8);
                try object.put(arena, key[0..smith.slice(key)], try fuzzValue(smith, arena, budget));
            }
            break :blk .{ .object = object };
        },
    };
}
