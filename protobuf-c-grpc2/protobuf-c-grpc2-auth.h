/*
 * Authentication for protobuf-c-grpc2: call credentials for clients and an
 * authenticator for servers. Both are plugin objects like the I/O and TLS
 * systems: embed the base struct as the first member of your own and fill in
 * the function pointers. The core only ever passes them what a call looks
 * like (ProtobufCGrpc2AuthCallInfo) and, on the server, the request headers it
 * asked for; no message is involved, so the decision is made before any
 * request data is parsed.
 *
 * Both hooks are asynchronous: they report their result by calling the `done`
 * function they are given, which may be done before the hook returns (the
 * fast path, which costs nothing extra) or later, for example after fetching
 * or refreshing a token. `done` is called exactly once, always from the
 * thread that runs the event loop, and the strings and arrays passed to a hook
 * are valid only until it returns: copy what you need to keep. A plugin that
 * works in other threads must post its answer back to the loop (see
 * ProtobufCGrpc2IoSystem::post).
 *
 * Credentials and the contents of headers are secrets: the library never logs
 * them, and sends credential headers with HPACK's "never index" flag.
 */
#ifndef PROTOBUF_C_GRPC2_AUTH_H
#define PROTOBUF_C_GRPC2_AUTH_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <protobuf-c/protobuf-c.h>
#include <protobuf-c-grpc2/protobuf-c-grpc2-svc.h>

#include "protobuf-c-grpc2-io.h"

#ifdef __cplusplus
extern "C" {
#endif

/** One HTTP/2 header (a gRPC metadata entry). Names are lower case. */
typedef struct ProtobufCGrpc2Header {
	const char *name;
	const char *value;
} ProtobufCGrpc2Header;

/** What a call is, as told to authentication plugins (authenticators and
 *  call credentials). Valid only during the hook. */
typedef struct ProtobufCGrpc2AuthCallInfo {
	/** sizeof(ProtobufCGrpc2AuthCallInfo) in the library that made it: fields
	 *  are only ever added at the end, so read a field only if
	 *  struct_size covers it. */
	size_t struct_size;
	const ProtobufCSvcDescriptor *service;
	const ProtobufCSvcMethodDescriptor *method;
	/** Server side: the identity of the TLS client if its certificate
	 *  was verified (see ProtobufCGrpc2ClientAuth and
	 *  ProtobufCGrpc2PeerIdentity), else NULL, as for a cleartext
	 *  connection or a client without a certificate. Always NULL on the
	 *  client side. */
	const char *peer;
	/** Client side: the call's ID, as `begin_call` is told it (and
	 *  protobuf_c_grpc2_client_next_call_id() foretells it), so that
	 *  credentials can find what the program has noted about the call.
	 *  0 on a server. */
	int64_t call_id;
} ProtobufCGrpc2AuthCallInfo;

/* ------------------------------------------------------------------ */
/* Clients: call credentials */

/**
 * The result of ProtobufCGrpc2CallCredentials::get. `status` is
 * PROTOBUF_C_ERROR_OK (0) with the `headers` to send with the call, or an
 * error status (typically UNAUTHENTICATED or UNAVAILABLE) and a `message`,
 * which fails the call. Header names must be lower case, must not start with
 * ':' or "grpc-", and are not to be content-type, te or user-agent; a bad
 * header fails the call with INTERNAL. The library copies the headers during
 * the call to `done`; they need only live that long.
 */
typedef void (*ProtobufCGrpc2CredentialsDone)(
	void *done_data, ProtobufCErrorCode status, const char *message,
	const ProtobufCGrpc2Header *headers, size_t n_headers);

typedef struct ProtobufCGrpc2CallCredentials ProtobufCGrpc2CallCredentials;
struct ProtobufCGrpc2CallCredentials {
	/**
	 * Supply the headers for one call that is about to start (at most
	 * once per call; the call waits for the answer, and its deadline keeps
	 * running meanwhile). `io` is the client's I/O system, for timers and
	 * the like. `info` is valid only until `get` returns (copy what you
	 * need to keep).
	 */
	void (*get)(ProtobufCGrpc2CallCredentials *self,
		    ProtobufCGrpc2IoSystem *io,
		    const ProtobufCGrpc2AuthCallInfo *info,
		    ProtobufCGrpc2CredentialsDone done, void *done_data);
	/**
	 * Optional. Release one reference, freeing the object with the last.
	 * Called when the client is freed; requests that are still
	 * outstanding must still be answered (or dropped, which leaks the
	 * call's memory).
	 */
	void (*destroy)(ProtobufCGrpc2CallCredentials *self);
	/** Optional. Take one reference; floating, as for
	 *  ProtobufCGrpc2IoSystem::ref. */
	void (*ref)(ProtobufCGrpc2CallCredentials *self);
};

/* ------------------------------------------------------------------ */
/* Servers: authenticator */

/**
 * The verdict of ProtobufCGrpc2ServerAuth::check. PROTOBUF_C_ERROR_OK lets
 * the call proceed; `principal` is then an optional identity (a user name, say)
 * that the handler can read with protobuf_c_grpc2_current_call_principal().
 * Any other status (UNAUTHENTICATED, PERMISSION_DENIED...) ends the call with
 * that status and `message`; the handler is never invoked.
 */
typedef void (*ProtobufCGrpc2AuthDone)(void *done_data,
				       ProtobufCErrorCode status,
				       const char *message,
				       const char *principal);

typedef struct ProtobufCGrpc2ServerAuth ProtobufCGrpc2ServerAuth;
struct ProtobufCGrpc2ServerAuth {
	/**
	 * Which request headers `check` wants to see, by lower case name.
	 * NULL (with n_header_names 0) means just "authorization". Read when
	 * the server is created.
	 */
	const char *const *header_names;
	size_t n_header_names;
	/**
	 * Decide whether a call may proceed, once its request headers are in
	 * and its method is known (unknown methods are answered
	 * UNIMPLEMENTED without asking). `headers` holds the requested
	 * headers that the request had, possibly none. While the answer is
	 * outstanding the library holds back the request's data, which flow
	 * control limits to one window, and the call's deadline keeps running.
	 *
	 * `info`, `headers` and everything they point to (names, values) are
	 * valid only until `check` returns, even if the answer comes later:
	 * copy what you need to keep. (`info->service` and `info->method`
	 * describe static data and stay valid; `info->peer` does not.)
	 */
	void (*check)(ProtobufCGrpc2ServerAuth *self,
		      const ProtobufCGrpc2AuthCallInfo *info,
		      const ProtobufCGrpc2Header *headers, size_t n_headers,
		      ProtobufCGrpc2AuthDone done, void *done_data);
	/** Optional; see ProtobufCGrpc2CallCredentials::destroy. */
	void (*destroy)(ProtobufCGrpc2ServerAuth *self);
	/** Optional; see ProtobufCGrpc2CallCredentials::ref. */
	void (*ref)(ProtobufCGrpc2ServerAuth *self);
};

/**
 * The principal that the authenticator gave the call whose handler is being
 * invoked, or NULL (no authenticator, or it gave none). Valid only during the
 * handler's `invoke` call, on the loop thread: copy it to keep it.
 */
const char *protobuf_c_grpc2_current_call_principal(void);

/* ------------------------------------------------------------------ */
/* Ready-made implementations (no dependencies) */

/** Options for protobuf_c_grpc2_call_credentials_new_bearer(). */
typedef struct ProtobufCGrpc2BearerCredentialsOptions {
	/** sizeof(ProtobufCGrpc2BearerCredentialsOptions). */
	size_t struct_size;
	/** Required: the token; copied. */
	const char *token;
} ProtobufCGrpc2BearerCredentialsOptions;

#define PROTOBUF_C_GRPC2_BEARER_CREDENTIALS_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2BearerCredentialsOptions) }

/**
 * Credentials that send "authorization: Bearer <token>" with every call.
 * Created floating, like the I/O systems. Returns NULL on failure.
 */
ProtobufCGrpc2CallCredentials *protobuf_c_grpc2_call_credentials_new_bearer(
	const ProtobufCGrpc2BearerCredentialsOptions *options);

/** Options for protobuf_c_grpc2_call_credentials_new_basic(). */
typedef struct ProtobufCGrpc2BasicCredentialsOptions {
	/** sizeof(ProtobufCGrpc2BasicCredentialsOptions). */
	size_t struct_size;
	/** Required: the user name, which must not contain ':'; copied. */
	const char *username;
	/** Required: the password; copied. */
	const char *password;
} ProtobufCGrpc2BasicCredentialsOptions;

#define PROTOBUF_C_GRPC2_BASIC_CREDENTIALS_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2BasicCredentialsOptions) }

/**
 * Credentials that send "authorization: Basic <base64(user:password)>" (RFC
 * 7617) with every call. Like all call credentials they are refused without
 * TLS unless the client allows insecure credentials: basic authentication
 * sends the password itself. Created floating. Returns NULL on failure (or if
 * the user name contains ':').
 *
 * There is no server counterpart: a server decides with a
 * ProtobufCGrpc2ServerAuth of its own that watches "authorization".
 */
ProtobufCGrpc2CallCredentials *protobuf_c_grpc2_call_credentials_new_basic(
	const ProtobufCGrpc2BasicCredentialsOptions *options);

/**
 * Checks a bearer token. Called with the token from the request (the
 * "authorization" header without its "Bearer " prefix); answer through `done`,
 * now or later. `token` and `info` are valid only until this function
 * returns, even if the answer comes later: copy what you need to keep.
 */
typedef void (*ProtobufCGrpc2BearerVerifyFn)(
	void *user_data, const char *token, const ProtobufCGrpc2AuthCallInfo *info,
	ProtobufCGrpc2AuthDone done, void *done_data);

/** Options for protobuf_c_grpc2_server_auth_new_bearer(). */
typedef struct ProtobufCGrpc2BearerAuthOptions {
	/** sizeof(ProtobufCGrpc2BearerAuthOptions). */
	size_t struct_size;
	/** Required. */
	ProtobufCGrpc2BearerVerifyFn verify;
	void *user_data;
	/** Optional: called with `user_data` when the authenticator is
	 *  destroyed. */
	void (*free_user_data)(void *user_data);
} ProtobufCGrpc2BearerAuthOptions;

#define PROTOBUF_C_GRPC2_BEARER_AUTH_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2BearerAuthOptions) }

/**
 * An authenticator for bearer tokens: a call with no "authorization: Bearer
 * ..." header is answered UNAUTHENTICATED without calling `verify`, the others
 * are decided by it. Created floating. Returns NULL on failure.
 */
ProtobufCGrpc2ServerAuth *protobuf_c_grpc2_server_auth_new_bearer(
	const ProtobufCGrpc2BearerAuthOptions *options);

/* ------------------------------------------------------------------ */
/* Servers: authorizers and basic authentication */

/**
 * An authorizer decides whether an authenticated caller may make a call: the
 * "what is this caller allowed to do" half that comes after "who is it". It
 * is a function plus the data that tells it about the caller (a role, a list
 * of permitted methods, a connection to a policy service...), which the
 * authenticator that knows the caller hands it.
 *
 * Answer through `done`, exactly once, now or later (from the loop thread):
 * PROTOBUF_C_ERROR_OK to allow the call, else PERMISSION_DENIED (or another
 * status) and a message. `principal` may be NULL, or replace the identity the
 * authenticator found. Answering before returning is the fast path and costs
 * nothing extra. `info` is valid only until the function returns, like the
 * arguments of ProtobufCGrpc2ServerAuth::check.
 */
typedef void (*ProtobufCGrpc2AuthorizerFn)(
	const ProtobufCGrpc2AuthCallInfo *info, void *authorizer_data,
	ProtobufCGrpc2AuthDone done, void *done_data);

/** The answer of ProtobufCGrpc2PasswordChecker::check: true if it matches. */
typedef void (*ProtobufCGrpc2CheckPasswordDone)(void *done_data, bool matches);

/**
 * Checks passwords against the hashed form stored for a user. A plugin object
 * like the others of this file: embed the struct as the first member of your
 * own (to keep a thread pool, a cost setting... in it) and fill in the
 * function pointers. A checker that needs no state can be one static object
 * with a NULL `destroy`.
 */
typedef struct ProtobufCGrpc2PasswordChecker ProtobufCGrpc2PasswordChecker;
struct ProtobufCGrpc2PasswordChecker {
	/** Optional: what the hash is, for logs and messages ("bcrypt",
	 *  "argon2id", "plain"...). Must stay valid as long as the checker. */
	const char *name;
	/**
	 * Check `password` against `hashed_password`, in whatever format
	 * that is: any hash (bcrypt, scrypt, argon2, PBKDF2...). Hashes that
	 * are slow on purpose should run somewhere else, such as a thread
	 * pool, and answer through `done` later, on the loop thread (an I/O
	 * system's `post` brings a result back to it): the loop keeps serving
	 * meanwhile. Answering before returning is the fast path. `done` is
	 * called exactly once. `password` and `hashed_password` are valid
	 * only until this function returns: copy them to keep them.
	 */
	void (*check)(ProtobufCGrpc2PasswordChecker *self,
		      const char *password, const char *hashed_password,
		      ProtobufCGrpc2CheckPasswordDone done, void *done_data);
	/** Optional. Frees the checker. Called once, when the authenticator
	 *  it was given to is destroyed, and not until every check that is
	 *  still outstanding has answered. */
	void (*destroy)(ProtobufCGrpc2PasswordChecker *self);
};

/**
 * A ready-made checker for tests and development: the "hashed" password is
 * the password itself, compared in constant time. Do not store plain
 * passwords. A static object: no need to destroy it.
 */
ProtobufCGrpc2PasswordChecker *protobuf_c_grpc2_password_checker_plain(void);

/** One user of a basic-authentication server. */
typedef struct ProtobufCGrpc2BasicAuthUser {
	/** Required, must not contain ':'; copied. */
	const char *username;
	/** Required: what the options' `password_checker` compares the password
	 *  with; copied. */
	const char *hashed_password;
	/** Optional: decides which calls this user may make, after the
	 *  password is right. NULL allows every call. */
	ProtobufCGrpc2AuthorizerFn authorizer;
	/** Passed to `authorizer`. */
	void *authorizer_data;
	/** Optional: called with `authorizer_data` when the authenticator is
	 *  destroyed. (Not called if its constructor fails.) */
	void (*destroy_authorizer_data)(void *authorizer_data);
} ProtobufCGrpc2BasicAuthUser;

/** Options for protobuf_c_grpc2_server_auth_new_basic(). */
typedef struct ProtobufCGrpc2BasicAuthOptions {
	/** sizeof(ProtobufCGrpc2BasicAuthOptions). */
	size_t struct_size;
	/** The users, copied; at most one entry per user name. */
	const ProtobufCGrpc2BasicAuthUser *users;
	size_t n_users;
	/** Required: the password checker. The authenticator takes
	 *  ownership of it (it calls `destroy` when it is destroyed itself),
	 *  unless the constructor fails, which leaves the checker alone. */
	ProtobufCGrpc2PasswordChecker *password_checker;
	/** Optional: a hash, in the format the checker takes, that is
	 *  checked (and its result ignored) when the user name is unknown.
	 *  Without it an unknown user is refused at once, which, with a slow
	 *  hash, tells a caller who measures the time that the user does not
	 *  exist. */
	const char *unknown_user_hashed_password;
} ProtobufCGrpc2BasicAuthOptions;

#define PROTOBUF_C_GRPC2_BASIC_AUTH_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2BasicAuthOptions) }

/**
 * An authenticator for HTTP basic authentication (RFC 7617), the server end
 * of protobuf_c_grpc2_call_credentials_new_basic(). A call without
 * "authorization: Basic ..." credentials, with a user or password that does
 * not check out, is answered UNAUTHENTICATED (the same message for an unknown
 * user and a wrong password). Otherwise the user's authorizer, if any,
 * decides; the principal the handler sees is the user name. The password
 * check and the authorizer may each answer later, and a call that is waiting
 * for them is held like any other pending authentication.
 *
 * The password arrives in the clear: use it only on TLS connections.
 * Created floating. Returns NULL on failure (bad options, a duplicate user
 * name, out of memory), without calling any of the destroy functions.
 */
ProtobufCGrpc2ServerAuth *protobuf_c_grpc2_server_auth_new_basic(
	const ProtobufCGrpc2BasicAuthOptions *options);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_AUTH_H */
