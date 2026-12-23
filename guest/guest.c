#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "quickjs.h"

#define SCRIPT_BYTES (64 * 1024 + 64)
#define RESULT_BYTES (64 * 1024)
#define REQUEST_BYTES (256 * 1024)
#define REPLY_BYTES (4 * 1024 * 1024)

static char source[SCRIPT_BYTES];
static char result[RESULT_BYTES];

__attribute__((import_module("mcp"), import_name("call")))
extern int32_t call_host(const char *request, uint32_t request_len,
                         char *reply, uint32_t reply_capacity);

uint32_t source_address(void) {
    return (uintptr_t)source;
}

uint32_t result_address(void) {
    return (uintptr_t)result;
}

static JSValue call_tool(JSContext *ctx, JSValueConst this_value, int argc,
                         JSValueConst *argv) {
    (void)this_value;
    if (argc == 0 || !JS_IsString(argv[0]) || argc > 2 ||
        (argc == 2 && (!JS_IsObject(argv[1]) || JS_IsArray(argv[1])))) {
        return JS_ThrowTypeError(ctx, "Use mcp.call(name, argumentsObject)");
    }

    JSValue request = JS_NewObjectProto(ctx, JS_NULL);
    if (JS_IsException(request)) {
        return request;
    }
    JSValue args = argc == 2 ? JS_DupValue(ctx, argv[1]) : JS_NewObject(ctx);
    if (JS_SetPropertyStr(ctx, request, "name", JS_DupValue(ctx, argv[0])) < 0) {
        JS_FreeValue(ctx, args);
        JS_FreeValue(ctx, request);
        return JS_EXCEPTION;
    }
    if (JS_IsException(args) || JS_SetPropertyStr(ctx, request, "arguments", args) < 0) {
        JS_FreeValue(ctx, request);
        return JS_EXCEPTION;
    }
    JSValue json = JS_JSONStringify(ctx, request, JS_UNDEFINED, JS_UNDEFINED);
    JS_FreeValue(ctx, request);
    if (JS_IsException(json)) {
        return json;
    }

    size_t len;
    const char *bytes = JS_ToCStringLen(ctx, &len, json);
    JS_FreeValue(ctx, json);
    if (bytes == NULL) {
        return JS_EXCEPTION;
    }
    if (len > REQUEST_BYTES) {
        JS_FreeCString(ctx, bytes);
        return JS_ThrowRangeError(ctx, "Tool arguments exceed 256 KiB");
    }

    char *reply = malloc(REPLY_BYTES + 1);
    if (reply == NULL) {
        JS_FreeCString(ctx, bytes);
        return JS_ThrowOutOfMemory(ctx);
    }
    int32_t reply_len = call_host(bytes, len, reply, REPLY_BYTES);
    JS_FreeCString(ctx, bytes);
    if (reply_len < 0 || reply_len > REPLY_BYTES) {
        free(reply);
        return JS_ThrowInternalError(ctx, "Tool bridge failed");
    }
    reply[reply_len] = '\0';
    JSValue value = JS_ParseJSON(ctx, reply, reply_len, "<mcp reply>");
    free(reply);
    return value;
}

static int32_t write_result(JSContext *ctx, JSValueConst value) {
    if (JS_IsException(value) || JS_PromiseState(ctx, value) != JS_PROMISE_NOT_A_PROMISE) {
        return -1;
    }
    JSValue json = JS_JSONStringify(ctx, value, JS_UNDEFINED, JS_UNDEFINED);
    if (JS_IsException(json) || JS_IsUndefined(json)) {
        return -1;
    }
    size_t len;
    const char *bytes = JS_ToCStringLen(ctx, &len, json);
    JS_FreeValue(ctx, json);
    if (bytes == NULL) {
        return -1;
    }
    int32_t size = -2;
    if (len <= RESULT_BYTES) {
        memcpy(result, bytes, len);
        size = len;
    }
    JS_FreeCString(ctx, bytes);
    return size;
}

int32_t evaluate(uint32_t source_len) {
    if (source_len >= sizeof(source)) {
        return -1;
    }

    JSRuntime *rt = JS_NewRuntime();
    if (rt == NULL) {
        return -1;
    }
    JS_SetMemoryLimit(rt, 56 * 1024 * 1024);
    JS_SetMaxStackSize(rt, 256 * 1024);
    JSContext *ctx = JS_NewContext(rt);
    if (ctx == NULL) {
        return -1;
    }

    JSValue global = JS_GetGlobalObject(ctx);
    JSValue mcp = JS_NewObjectProto(ctx, JS_NULL);
    if (JS_IsException(mcp) ||
        JS_DefinePropertyValueStr(ctx, mcp, "call",
                                  JS_NewCFunction(ctx, call_tool, "call", 2), 0) < 0 ||
        JS_DefinePropertyValueStr(ctx, global, "mcp", mcp, 0) < 0) {
        return -1;
    }
    source[source_len] = '\0';
    JSValue value = JS_Eval(ctx, source, source_len, "<code_read>", JS_EVAL_TYPE_GLOBAL);
    // Wasmi discards the entire instance immediately after this call.
    return write_result(ctx, value);
}
