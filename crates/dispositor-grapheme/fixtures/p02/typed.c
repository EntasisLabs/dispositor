/* Authored freestanding C fixture: checks one entire typed JSON request on the
 * wire. Intentionally not a general-purpose JSON parser or plugin library. */
typedef unsigned int u32;
typedef struct { void *base; u32 len; } iovec;
__attribute__((import_module("wasi_snapshot_preview1"), import_name("fd_read")))
extern int wasi_read(u32 fd, const iovec *iov, u32 count, u32 *read);
__attribute__((import_module("wasi_snapshot_preview1"), import_name("fd_write")))
extern int wasi_write(u32 fd, const iovec *iov, u32 count, u32 *written);

static const char request[] =
    "{\"args\":{\"__input\":{\"integration\":\"portable\",\"payload\":{\"flags\":[true,null,7],"
    "\"name\":\" café \"},\"plan_revision\":\"p02-fixture-v1\",\"record_id\":\"fixture-7\","
    "\"schema_version\":1,\"tenant\":\"fixture\"},\"message\":\"A\"},\"module\":\"core\",\"op\":\"echo\"}";
static char success[] =
    "{\"data\":{\"flags\":[true,null,7],\"name\":\"café\",\"toolchain\":\"c-clang\"},"
    "\"meta\":{\"fixture\":true},\"error\":null}";
static char error[] = "{\"data\":null,\"meta\":{},\"error\":\"unexpected fixture request\"}";

void _start(void) {
    char bytes[sizeof(request)];  /* includes one extra byte to detect trailing input */
    u32 used = 0;
    while (used < sizeof(bytes)) {
        u32 n = 0;
        iovec iov = {bytes + used, sizeof(bytes) - used};
        if (wasi_read(0, &iov, 1, &n) || !n) break;
        used += n;
    }
    int matches = used == sizeof(request) - 1;
    for (u32 i = 0; matches && i < used; ++i) matches = bytes[i] == request[i];
    char *out = matches ? success : error;
    u32 remaining = matches ? sizeof(success) - 1 : sizeof(error) - 1;
    while (remaining) {
        u32 n = 0;
        iovec iov = {out, remaining};
        if (wasi_write(1, &iov, 1, &n) || !n) break;
        out += n;
        remaining -= n;
    }
}
