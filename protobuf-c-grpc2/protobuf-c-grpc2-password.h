/*
 * Password checkers for basic authentication
 * (library: protobuf-c-grpc2-password).
 *
 * Plugins for ProtobufCGrpc2BasicAuthOptions::password_checker (see
 * protobuf-c-grpc2-auth.h) that verify real password hashes. Good hashes are
 * slow on purpose, so these checkers run the verification on a small pool of
 * worker threads and answer on the event loop's thread through the I/O
 * system's `post`; the loop keeps serving meanwhile. They therefore need an
 * I/O system with `post` (all of this library's adapters but the dispatch one
 * have it).
 *
 * The library is built when at least one of its hash libraries is found; a
 * constructor whose library is missing returns NULL, so check for that:
 *
 *   crypt    crypt_r(3) from libcrypt (libxcrypt or the C library): verifies
 *            whatever its crypt supports, in the "modular crypt" format:
 *            bcrypt ("$2b$..."), sha512-crypt ("$6$..."), yescrypt ("$y$...")
 *            and so on. The set depends on the system; bcrypt is not
 *            available on macOS.
 *   sodium   libsodium: argon2id and argon2i ("$argon2id$..."), as made by
 *            crypto_pwhash_str(), and scrypt ("$7$..."), as made by
 *            crypto_pwhash_scryptsalsa208sha256_str(). Portable.
 *
 * A hash the checker does not recognise never matches.
 */
#ifndef PROTOBUF_C_GRPC2_PASSWORD_H
#define PROTOBUF_C_GRPC2_PASSWORD_H

#include "protobuf-c-grpc2-auth.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Options of the threaded checkers. Like the other options structs of this
 * library, set `struct_size` to sizeof the struct (the _INIT macro does) and
 * leave the fields you do not use zeroed.
 */
typedef struct ProtobufCGrpc2ThreadedCheckerOptions {
	/** sizeof(ProtobufCGrpc2ThreadedCheckerOptions). */
	size_t struct_size;
	/** Required: the I/O system of the loop the answers are delivered on,
	 *  which must have `post`. The checker takes a reference to it (see
	 *  ProtobufCGrpc2IoSystem::ref) and releases it when destroyed. */
	ProtobufCGrpc2IoSystem *io;
	/** The number of worker threads, which is how many checks run at once;
	 *  0 means 2. Further checks wait their turn. */
	unsigned n_threads;
} ProtobufCGrpc2ThreadedCheckerOptions;

#define PROTOBUF_C_GRPC2_THREADED_CHECKER_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2ThreadedCheckerOptions) }

/**
 * A checker on crypt_r(3), named "crypt". Returns NULL on failure, or if the
 * library was built without libcrypt. Like any password checker it belongs to
 * the authenticator it is given to; if you never give it to one, call its
 * `destroy`, which waits for the checks still running.
 */
ProtobufCGrpc2PasswordChecker *
protobuf_c_grpc2_password_checker_new_crypt(
	const ProtobufCGrpc2ThreadedCheckerOptions *options);

/**
 * A checker on libsodium, named "sodium" (see above for the formats). Returns
 * NULL on failure, or if the library was built without libsodium.
 */
ProtobufCGrpc2PasswordChecker *
protobuf_c_grpc2_password_checker_new_sodium(
	const ProtobufCGrpc2ThreadedCheckerOptions *options);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_PASSWORD_H */
