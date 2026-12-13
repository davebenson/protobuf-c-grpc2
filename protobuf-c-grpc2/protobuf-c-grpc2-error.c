/*
 * Copyright (c) 2008-2025, Dave Benson and the protobuf-c authors.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met:
 *
 *     * Redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer.
 *
 *     * Redistributions in binary form must reproduce the above
 * copyright notice, this list of conditions and the following disclaimer
 * in the documentation and/or other materials provided with the
 * distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

/* ProtobufCError: see protobuf-c-grpc2-error.h. */

#include <stdlib.h>

#include "protobuf-c-grpc2-error.h"

void
protobuf_c_error_init(ProtobufCError *error)
{
	static const ProtobufCError nothing = PROTOBUF_C_ERROR_INIT;

	*error = nothing;
}

void
protobuf_c_error_clear(ProtobufCError *error)
{
	ProtobufCErrorDetail *detail = error->details;

	while (detail != NULL) {
		ProtobufCErrorDetail *next = detail->next;

		if (detail->key->destroy != NULL)
			detail->key->destroy(detail->key, detail->data);
		free(detail);
		detail = next;
	}
	if (error->flags & PROTOBUF_C_ERROR_FLAG_MESSAGE_OWNED)
		free((char *) error->message);
	protobuf_c_error_init(error);
}

void
protobuf_c_error_add_detail(ProtobufCError *error,
			    const ProtobufCErrorDetailKey *key, void *data)
{
	ProtobufCErrorDetail *detail = malloc(sizeof(*detail));

	if (detail == NULL) {
		if (key->destroy != NULL)
			key->destroy(key, data);
		return;
	}
	detail->key = key;
	detail->data = data;
	detail->next = error->details;
	detail->flags = 0;
	detail->reserved = NULL;
	error->details = detail;
}

void *
protobuf_c_error_get_detail(const ProtobufCError *error,
			    const ProtobufCErrorDetailKey *key)
{
	const ProtobufCErrorDetail *detail;

	for (detail = error->details; detail != NULL; detail = detail->next)
		if (detail->key == key)
			return detail->data;
	return NULL;
}

/* ---- the detail of a TLS failure ---- */

#include <stdio.h>
#include "protobuf-c-grpc2-io.h"

static void
tls_failure_to_string(const ProtobufCErrorDetailKey *key, const void *data,
		      ProtobufCBuffer *out)
{
	const ProtobufCGrpc2TlsFailure *f = data;
	char text[512];
	int n;

	(void) key;
	n = snprintf(text, sizeof text, "%s: %s (code %ld", f->library,
		     f->message != NULL ? f->message : "?", f->library_code);
	if (f->alert >= 0 && n > 0 && (size_t) n < sizeof text)
		n += snprintf(text + n, sizeof text - (size_t) n, ", peer alert %d", f->alert);
	if (n > 0 && (size_t) n < sizeof text)
		n += snprintf(text + n, sizeof text - (size_t) n, "%s)",
			      f->during_handshake ? ", in the handshake" : "");
	if (n > 0)
		out->append(out, (size_t) n < sizeof text ? (size_t) n : sizeof text - 1,
			    (const uint8_t *) text);
}

const ProtobufCErrorDetailKey protobuf_c_grpc2_tls_failure_key = {
	"tls-failure", NULL, tls_failure_to_string, 0, NULL
};
