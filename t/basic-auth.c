/*
 * The basic-authentication server plugin, called directly (no loop, no
 * network): decoding, the password checker (immediate and deferred), per-user
 * authorizers, the unknown-user decoy, lifetimes and destruction.
 */
#include <assert.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"

/* ---- what the authenticator told us ---- */
static int n_done, last_status;
static char last_message[64], last_principal[64];
static int principal_given;

static void
verdict(void *data, int status, const char *message, const char *principal)
{
	(void) data;
	n_done++;
	last_status = status;
	snprintf(last_message, sizeof last_message, "%s", message ? message : "");
	principal_given = principal != NULL;
	snprintf(last_principal, sizeof last_principal, "%s", principal ? principal : "");
}

/* ---- a password checker that can answer later, like a thread pool ---- */
static int n_checks, defer;
static char seen_password[64], seen_hash[64];
static ProtobufCGrpc2CheckPasswordDone held_done;
static void *held_data;
static bool held_matches;
static int checker_freed;

static void
checker_check(ProtobufCGrpc2PasswordChecker *self, const char *password,
	      const char *hashed, ProtobufCGrpc2CheckPasswordDone done,
	      void *done_data)
{
	(void) self;
	n_checks++;
	snprintf(seen_password, sizeof seen_password, "%s", password);
	snprintf(seen_hash, sizeof seen_hash, "%s", hashed);
	held_matches = strncmp(hashed, "H:", 2) == 0 &&
		       strcmp(hashed + 2, password) == 0;	/* "H:" + password */
	if (defer) {
		held_done = done;
		held_data = done_data;
	} else {
		done(done_data, held_matches);
	}
}

static void
release_held(void)
{
	ProtobufCGrpc2CheckPasswordDone d = held_done;

	assert(d != NULL);
	held_done = NULL;
	d(held_data, held_matches);
}

static int checker_refs_taken;

static void
checker_ref(ProtobufCGrpc2PasswordChecker *self)
{
	(void) self;
	checker_refs_taken++;
}

static void
checker_destroy(ProtobufCGrpc2PasswordChecker *self)
{
	(void) self;
	checker_freed++;
}

static ProtobufCGrpc2PasswordChecker the_checker = {
	"test", checker_check, checker_destroy, checker_ref
};

/* ---- authorizers ---- */
static int authorizer_calls, authz_defer, authorizers_freed;
static char authz_seen_peer[64];
static ProtobufCGrpc2AuthDone authz_done;
static void *authz_done_data;

static void
authorizer(const ProtobufCGrpc2CallInfo *info, void *data,
	   ProtobufCGrpc2AuthDone done, void *done_data)
{
	const char *mode = data;

	authorizer_calls++;
	snprintf(authz_seen_peer, sizeof authz_seen_peer, "%s",
		 info->peer ? info->peer : "(none)");
	if (strcmp(mode, "deny") == 0) {
		done(done_data, PROTOBUF_C_GRPC2_PERMISSION_DENIED, "no", NULL);
	} else if (strcmp(mode, "rename") == 0) {
		done(done_data, PROTOBUF_C_GRPC2_OK, NULL, "admin-role");
	} else if (authz_defer) {
		authz_done = done;
		authz_done_data = done_data;
	} else {
		done(done_data, PROTOBUF_C_GRPC2_OK, NULL, NULL);
	}
}

static void
free_authorizer_data(void *data)
{
	(void) data;
	authorizers_freed++;
}

/* ---- helpers ---- */
static const char b64[] =
	"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

static void
encode(const char *s, char *out)
{
	size_t n = strlen(s), i;

	for (i = 0; i < n; i += 3) {
		unsigned v = (unsigned char) s[i] << 16;

		if (i + 1 < n) v |= (unsigned char) s[i + 1] << 8;
		if (i + 2 < n) v |= (unsigned char) s[i + 2];
		*out++ = b64[v >> 18 & 63];
		*out++ = b64[v >> 12 & 63];
		*out++ = i + 1 < n ? b64[v >> 6 & 63] : '=';
		*out++ = i + 2 < n ? b64[v & 63] : '=';
	}
	*out = 0;
}

static ProtobufCGrpc2ServerAuth *auth;
static ProtobufCGrpc2CallInfo info = { sizeof(ProtobufCGrpc2CallInfo) };

/* Run one check with "authorization: <scheme> base64(user:pass)". */
static void
check_cred(const char *scheme, const char *userpass)
{
	char enc[200], value[256];
	ProtobufCGrpc2Header h = { "authorization", value };

	encode(userpass, enc);
	snprintf(value, sizeof value, "%s%s", scheme, enc);
	auth->check(auth, &info, &h, 1, verdict, NULL);
}

static void
check_raw(const char *value)
{
	ProtobufCGrpc2Header h = { "authorization", value };

	auth->check(auth, &info, &h, 1, verdict, NULL);
}

#define expect(s, m) expect_at(__LINE__, s, m)
static void
expect_at(int line, int status, const char *message)
{
	if (n_done != 1 || last_status != status)
		fprintf(stderr, "line %d: n_done=%d status=%d (wanted %d)\n",
			line, n_done, last_status, status);
	assert(n_done == 1);
	assert(last_status == status);
	if (message != NULL)
		assert(strcmp(last_message, message) == 0);
	n_done = 0;
}

int
main(void)
{
	static char data_deny[] = "deny", data_rename[] = "rename",
		    data_wait[] = "wait";
	ProtobufCGrpc2BasicAuthUser users[] = {
		{ "alice", "H:wonderland", NULL, NULL, NULL },
		{ "bob", "H:builder", authorizer, data_deny, free_authorizer_data },
		{ "carol", "H:p:w:d", authorizer, data_rename, free_authorizer_data },
		{ "dave", "H:", authorizer, data_wait, free_authorizer_data },
	};
	ProtobufCGrpc2BasicAuthOptions o = PROTOBUF_C_GRPC2_BASIC_AUTH_OPTIONS_INIT;
	ProtobufCGrpc2BasicAuthUser dup[2] = {
		{ "x", "H:1", NULL, NULL, NULL }, { "x", "H:2", NULL, NULL, NULL } };
	ProtobufCGrpc2BasicAuthUser colon = { "a:b", "H:1", NULL, NULL, NULL };

	/* bad options */
	assert(protobuf_c_grpc2_server_auth_new_basic(NULL) == NULL);
	assert(protobuf_c_grpc2_server_auth_new_basic(&o) == NULL);	/* no checker */
	o.password_checker = &the_checker;
	o.users = dup;
	o.n_users = 2;
	assert(protobuf_c_grpc2_server_auth_new_basic(&o) == NULL);	/* duplicate */
	o.users = &colon;
	o.n_users = 1;
	assert(protobuf_c_grpc2_server_auth_new_basic(&o) == NULL);	/* ':' in name */
	o.users = NULL;
	assert(protobuf_c_grpc2_server_auth_new_basic(&o) == NULL);
	assert(checker_freed == 0 && authorizers_freed == 0);	/* not ours yet */
	assert(checker_refs_taken == 0);

	o.users = users;
	o.n_users = 4;
	auth = protobuf_c_grpc2_server_auth_new_basic(&o);
	assert(auth != NULL);
	assert(checker_refs_taken == 1);	/* taken over by the authenticator */
	auth->ref(auth);			/* claim the floating reference */

	/* the fast path: the verdict is in before check returns */
	check_cred("Basic ", "alice:wonderland");
	expect(PROTOBUF_C_GRPC2_OK, NULL);
	assert(strcmp(last_principal, "alice") == 0);
	assert(strcmp(seen_password, "wonderland") == 0);
	assert(strcmp(seen_hash, "H:wonderland") == 0);

	/* the scheme is case-insensitive, extra spaces are fine */
	check_cred("basic  ", "alice:wonderland");
	expect(PROTOBUF_C_GRPC2_OK, NULL);
	check_cred("BASIC ", "alice:wonderland");
	expect(PROTOBUF_C_GRPC2_OK, NULL);

	/* wrong password, unknown user: the same answer; no decoy, no check */
	n_checks = 0;
	check_cred("Basic ", "alice:wrong");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, "invalid credentials");
	assert(n_checks == 1 && !principal_given);
	check_cred("Basic ", "mallory:wonderland");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, "invalid credentials");
	assert(n_checks == 1);

	/* colons in the password, empty password */
	check_cred("Basic ", "carol:p:w:d");
	expect(PROTOBUF_C_GRPC2_OK, NULL);
	assert(strcmp(last_principal, "admin-role") == 0);	/* authorizer's */
	assert(strcmp(seen_password, "p:w:d") == 0);
	check_cred("Basic ", "dave:");
	expect(PROTOBUF_C_GRPC2_OK, NULL);

	/* malformed or missing credentials never reach the checker */
	n_checks = 0;
	check_raw("Basic !!!!");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, "missing or malformed credentials");
	check_raw("Basic ");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	check_raw("Basic YWxpY2U=");		/* "alice", no colon */
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	check_raw("Basic YWxpY2U6d29uZGVybGFuZA=x");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	check_raw("Bearer abc");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	check_raw("Basicxyz");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	auth->check(auth, &info, NULL, 0, verdict, NULL);
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	assert(n_checks == 0);
	/* an embedded NUL is refused rather than truncating the password */
	check_raw("Basic YWxpY2U6YQBi");	/* "alice:a\0b" */
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	assert(n_checks == 0);

	/* an authorizer can refuse */
	authorizer_calls = 0;
	info.peer = "spiffe://peer";
	check_cred("Basic ", "bob:builder");
	expect(PROTOBUF_C_GRPC2_PERMISSION_DENIED, "no");
	assert(authorizer_calls == 1 && !principal_given);
	assert(strcmp(authz_seen_peer, "spiffe://peer") == 0);
	info.peer = NULL;
	check_cred("Basic ", "bob:wrong");	/* the authorizer is not asked */
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
	assert(authorizer_calls == 1);

	/* a deferred password check: nothing until the checker answers; the
	 * password is gone from our side by then */
	defer = 1;
	check_cred("Basic ", "alice:wonderland");
	assert(n_done == 0 && held_done != NULL);
	release_held();
	expect(PROTOBUF_C_GRPC2_OK, NULL);
	assert(strcmp(last_principal, "alice") == 0);

	/* ... and a deferred authorizer after a deferred check */
	authz_defer = 1;
	check_cred("Basic ", "dave:");
	assert(n_done == 0);
	release_held();
	assert(n_done == 0 && authz_done != NULL);
	{
		ProtobufCGrpc2AuthDone d = authz_done;
		authz_done = NULL;
		d(authz_done_data, PROTOBUF_C_GRPC2_PERMISSION_DENIED, "later", NULL);
	}
	expect(PROTOBUF_C_GRPC2_PERMISSION_DENIED, "later");
	authz_defer = 0;

	/* the authenticator may be released while a check is in flight: the
	 * check still completes, and the plugin goes away after it */
	check_cred("Basic ", "alice:wonderland");
	assert(n_done == 0);
	auth->destroy(auth);			/* the server lets go */
	assert(checker_freed == 0 && authorizers_freed == 0);
	release_held();
	expect(PROTOBUF_C_GRPC2_OK, NULL);
	assert(checker_freed == 1 && authorizers_freed == 3);
	defer = 0;

	/* the decoy: with it, an unknown user costs one check, answered no
	 * even when the "hash" matches */
	o.unknown_user_hashed_password = "H:mallory-pw";
	auth = protobuf_c_grpc2_server_auth_new_basic(&o);
	assert(auth != NULL);
	auth->ref(auth);
	n_checks = 0;
	check_cred("Basic ", "mallory:mallory-pw");
	expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, "invalid credentials");
	assert(n_checks == 1 && strcmp(seen_hash, "H:mallory-pw") == 0);
	auth->destroy(auth);
	assert(checker_freed == 2 && authorizers_freed == 6);

	/* the stock plain checker: a static object, named */
	assert(strcmp(protobuf_c_grpc2_password_checker_plain()->name, "plain") == 0);
	{
		ProtobufCGrpc2BasicAuthOptions p = PROTOBUF_C_GRPC2_BASIC_AUTH_OPTIONS_INIT;
		ProtobufCGrpc2BasicAuthUser u = { "u", "secret", NULL, NULL, NULL };

		p.users = &u;
		p.n_users = 1;
		p.password_checker = protobuf_c_grpc2_password_checker_plain();
		auth = protobuf_c_grpc2_server_auth_new_basic(&p);
		assert(auth != NULL);
		auth->ref(auth);
		check_cred("Basic ", "u:secret");
		expect(PROTOBUF_C_GRPC2_OK, NULL);
		check_cred("Basic ", "u:secre");
		expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
		check_cred("Basic ", "u:secrets");
		expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
		check_cred("Basic ", "u:");
		expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
		auth->destroy(auth);
	}

	/* an empty user list is legal and refuses everyone */
	{
		ProtobufCGrpc2BasicAuthOptions p = PROTOBUF_C_GRPC2_BASIC_AUTH_OPTIONS_INIT;

		p.password_checker = protobuf_c_grpc2_password_checker_plain();
		auth = protobuf_c_grpc2_server_auth_new_basic(&p);
		assert(auth != NULL);
		auth->ref(auth);
		check_cred("Basic ", "u:secret");
		expect(PROTOBUF_C_GRPC2_UNAUTHENTICATED, NULL);
		auth->destroy(auth);
	}

	printf("basic-auth: ok\n");
	return 0;
}
