/*
 * Ready-made authentication plugins: bearer-token and basic-auth credentials
 * for clients and a bearer-token authenticator for servers.
 */
#include <strings.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2-internal.h"

/* ---- client: a fixed bearer token ---- */

typedef struct {
	ProtobufCGrpc2CallCredentials base;	/* must be first */
	int refs;
	int floating;
	char *value;			/* "Bearer <token>" */
} BearerCredentials;

static void
bearer_get(ProtobufCGrpc2CallCredentials *self, ProtobufCGrpc2IoSystem *io,
	   const ProtobufCGrpc2CallInfo *info,
	   ProtobufCGrpc2CredentialsDone done, void *done_data)
{
	BearerCredentials *b = (BearerCredentials *) self;
	ProtobufCGrpc2Header h;
	(void) io; (void) info;

	h.name = "authorization";
	h.value = b->value;
	done(done_data, PROTOBUF_C_GRPC2_OK, NULL, &h, 1);	/* at once */
}

static void
bearer_ref(ProtobufCGrpc2CallCredentials *self)
{
	BearerCredentials *b = (BearerCredentials *) self;

	if (b->floating)
		b->floating = 0;
	else
		b->refs++;
}

static void
bearer_destroy(ProtobufCGrpc2CallCredentials *self)
{
	BearerCredentials *b = (BearerCredentials *) self;

	if (--b->refs > 0)
		return;
	if (b->value != NULL) {
		memset(b->value, 0, strlen(b->value));	/* a secret */
		free(b->value);
	}
	free(b);
}

/* Credentials that send `prefix` + `text` as the authorization header. */
static ProtobufCGrpc2CallCredentials *
fixed_credentials_new(const char *value)
{
	BearerCredentials *b = calloc(1, sizeof(*b));

	if (b == NULL)
		return NULL;
	b->value = strdup(value);
	if (b->value == NULL) {
		free(b);
		return NULL;
	}
	b->base.get = bearer_get;
	b->base.destroy = bearer_destroy;
	b->base.ref = bearer_ref;
	b->refs = 1;
	b->floating = 1;
	return &b->base;
}

ProtobufCGrpc2CallCredentials *
protobuf_c_grpc2_call_credentials_new_bearer(
	const ProtobufCGrpc2BearerCredentialsOptions *options)
{
	ProtobufCGrpc2BearerCredentialsOptions o;
	ProtobufCGrpc2CallCredentials *c;
	char *value;

	if (options == NULL ||
	    PROTOBUF_C_GRPC2__COPY_OPTIONS(&o, options) != 0 || o.token == NULL)
		return NULL;
	value = malloc(strlen(o.token) + sizeof "Bearer ");
	if (value == NULL)
		return NULL;
	strcpy(value, "Bearer ");
	strcat(value, o.token);
	c = fixed_credentials_new(value);
	memset(value, 0, strlen(value));	/* a secret */
	free(value);
	return c;
}

/* ---- client: basic authentication (RFC 7617) ---- */

static const char b64_alphabet[] =
	"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/* Standard base64 with padding, written to `out` (4 * ceil(n / 3) bytes,
 * plus a NUL). */
static void
base64_encode(const unsigned char *in, size_t n, char *out)
{
	while (n >= 3) {
		out[0] = b64_alphabet[in[0] >> 2];
		out[1] = b64_alphabet[((in[0] & 3) << 4) | (in[1] >> 4)];
		out[2] = b64_alphabet[((in[1] & 15) << 2) | (in[2] >> 6)];
		out[3] = b64_alphabet[in[2] & 63];
		in += 3; n -= 3; out += 4;
	}
	if (n > 0) {
		out[0] = b64_alphabet[in[0] >> 2];
		if (n == 1) {
			out[1] = b64_alphabet[(in[0] & 3) << 4];
			out[2] = '=';
		} else {
			out[1] = b64_alphabet[((in[0] & 3) << 4) | (in[1] >> 4)];
			out[2] = b64_alphabet[(in[1] & 15) << 2];
		}
		out[3] = '=';
		out += 4;
	}
	*out = 0;
}

ProtobufCGrpc2CallCredentials *
protobuf_c_grpc2_call_credentials_new_basic(
	const ProtobufCGrpc2BasicCredentialsOptions *options)
{
	ProtobufCGrpc2BasicCredentialsOptions o;
	ProtobufCGrpc2CallCredentials *c;
	size_t nu, np, n;
	unsigned char *pair;
	char *value;

	if (options == NULL ||
	    PROTOBUF_C_GRPC2__COPY_OPTIONS(&o, options) != 0 ||
	    o.username == NULL || o.password == NULL ||
	    strchr(o.username, ':') != NULL)	/* it would end the user-id */
		return NULL;
	nu = strlen(o.username);
	np = strlen(o.password);
	n = nu + 1 + np;
	pair = malloc(n);
	value = malloc(sizeof "Basic " + (n + 2) / 3 * 4);
	if (pair == NULL || value == NULL) {
		free(pair);
		free(value);
		return NULL;
	}
	memcpy(pair, o.username, nu);
	pair[nu] = ':';
	memcpy(pair + nu + 1, o.password, np);
	strcpy(value, "Basic ");
	base64_encode(pair, n, value + 6);
	c = fixed_credentials_new(value);
	memset(pair, 0, n);			/* secrets */
	memset(value, 0, strlen(value));
	free(pair);
	free(value);
	return c;
}

/* ---- server: bearer tokens, decided by a callback ---- */

typedef struct {
	ProtobufCGrpc2ServerAuth base;		/* must be first */
	int refs;
	int floating;
	ProtobufCGrpc2BearerVerifyFn verify;
	void *user_data;
	void (*free_user_data)(void *);
} BearerAuth;

static void
bearer_check(ProtobufCGrpc2ServerAuth *self, const ProtobufCGrpc2CallInfo *info,
	     const ProtobufCGrpc2Header *headers, size_t n_headers,
	     ProtobufCGrpc2AuthDone done, void *done_data)
{
	BearerAuth *a = (BearerAuth *) self;
	size_t i;

	for (i = 0; i < n_headers; i++) {
		const char *v;

		if (strcmp(headers[i].name, "authorization") != 0)
			continue;
		v = headers[i].value;
		if (strlen(v) > 7 && strncasecmp(v, "Bearer ", 7) == 0) {
			a->verify(a->user_data, v + 7, info, done, done_data);
			return;
		}
	}
	done(done_data, PROTOBUF_C_GRPC2_UNAUTHENTICATED,
	     "missing or malformed credentials", NULL);
}

static void
bearer_auth_ref(ProtobufCGrpc2ServerAuth *self)
{
	BearerAuth *a = (BearerAuth *) self;

	if (a->floating)
		a->floating = 0;
	else
		a->refs++;
}

static void
bearer_auth_destroy(ProtobufCGrpc2ServerAuth *self)
{
	BearerAuth *a = (BearerAuth *) self;

	if (--a->refs > 0)
		return;
	if (a->free_user_data != NULL)
		a->free_user_data(a->user_data);
	free(a);
}

ProtobufCGrpc2ServerAuth *
protobuf_c_grpc2_server_auth_new_bearer(const ProtobufCGrpc2BearerAuthOptions *options)
{
	ProtobufCGrpc2BearerAuthOptions o;
	BearerAuth *a;

	if (options == NULL ||
	    PROTOBUF_C_GRPC2__COPY_OPTIONS(&o, options) != 0 || o.verify == NULL)
		return NULL;
	a = calloc(1, sizeof(*a));
	if (a == NULL)
		return NULL;
	a->verify = o.verify;
	a->user_data = o.user_data;
	a->free_user_data = o.free_user_data;
	a->base.check = bearer_check;
	a->base.destroy = bearer_auth_destroy;
	a->base.ref = bearer_auth_ref;
	a->refs = 1;
	a->floating = 1;
	return &a->base;
}

