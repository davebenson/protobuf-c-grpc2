/*
 * Password checkers that verify on worker threads.
 *
 * check() copies the password and the hash into a job and queues it; a worker
 * verifies, wipes its copy of the password and posts the answer to the loop
 * with the I/O system's `post`, where `done` is called. The authenticator
 * destroys the checker only after every check has answered, so the queue is
 * empty by then and destroy() only has to stop and join the workers.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdbool.h>
#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "protobuf-c-grpc2-password.h"

#ifdef HAVE_CRYPT
#include <crypt.h>
#endif
#ifdef HAVE_SODIUM
#include <sodium.h>
#endif

typedef struct Pool Pool;
typedef struct Job Job;

struct Job {
	Job *next;
	Pool *pool;
	char *password;
	size_t password_len;
	char *hashed;
	ProtobufCGrpc2CheckPasswordDone done;
	void *done_data;
	bool matches;
};

struct Pool {
	ProtobufCGrpc2PasswordChecker base;	/* must be first */
	ProtobufCGrpc2IoSystem *io;
	/* Verify on a worker thread; `scratch` is that thread's own memory of
	 * `scratch_size` bytes. */
	bool (*verify)(void *scratch, const char *password, const char *hashed);
	size_t scratch_size;
	pthread_mutex_t mutex;
	pthread_cond_t cond;
	Job *head, *tail;
	bool stop;
	pthread_t *threads;
	unsigned n_threads;
};

/* Not optimised away, unlike memset() before free(). */
static void
wipe(void *p, size_t n)
{
	volatile unsigned char *v = p;

	while (n-- > 0)
		*v++ = 0;
}

#ifdef HAVE_CRYPT
static bool
equal_const_time(const char *a, const char *b)
{
	size_t la = strlen(a), lb = strlen(b), i;
	unsigned char diff = la != lb;

	for (i = 0; i < la && i < lb; i++)
		diff |= (unsigned char) (a[i] ^ b[i]);
	return diff == 0;
}
#endif

/* ---- the answer, on the loop thread ---- */

static void
job_answer(void *arg)
{
	Job *job = arg;
	ProtobufCGrpc2CheckPasswordDone done = job->done;
	void *done_data = job->done_data;
	bool matches = job->matches;

	free(job->hashed);
	free(job);
	done(done_data, matches);
}

/* ---- workers ---- */

static void *
worker_main(void *arg)
{
	Pool *p = arg;
	void *scratch = calloc(1, p->scratch_size ? p->scratch_size : 1);

	for (;;) {
		Job *job;
		int tries;

		pthread_mutex_lock(&p->mutex);
		while (p->head == NULL && !p->stop)
			pthread_cond_wait(&p->cond, &p->mutex);
		job = p->head;
		if (job == NULL) {		/* stopping */
			pthread_mutex_unlock(&p->mutex);
			break;
		}
		p->head = job->next;
		if (p->head == NULL)
			p->tail = NULL;
		pthread_mutex_unlock(&p->mutex);

		job->matches = scratch != NULL &&
			       p->verify(scratch, job->password, job->hashed);
		wipe(job->password, job->password_len);
		free(job->password);
		job->password = NULL;
		if (p->scratch_size > 0 && scratch != NULL)
			wipe(scratch, p->scratch_size);

		/* post() only fails when out of memory: try for a while */
		for (tries = 0; tries < 1000; tries++) {
			struct timespec ts = { 0, 1000000 };

			if (p->io->post(p->io, job_answer, job) == 0)
				break;
			nanosleep(&ts, NULL);
		}
		if (tries == 1000)	/* give up: the answer comes from here */
			job_answer(job);
	}
	free(scratch);
	return NULL;
}

static void
pool_check(ProtobufCGrpc2PasswordChecker *self, const char *password,
	   const char *hashed, ProtobufCGrpc2CheckPasswordDone done,
	   void *done_data)
{
	Pool *p = (Pool *) self;
	Job *job = calloc(1, sizeof(*job));

	if (job != NULL) {
		job->pool = p;
		job->password_len = strlen(password) + 1;
		job->password = malloc(job->password_len);
		job->hashed = strdup(hashed);
		if (job->password == NULL || job->hashed == NULL) {
			if (job->password != NULL) {
				wipe(job->password, job->password_len);
				free(job->password);
			}
			free(job->hashed);
			free(job);
			job = NULL;
		}
	}
	if (job == NULL) {		/* out of memory: nobody gets in */
		done(done_data, false);
		return;
	}
	memcpy(job->password, password, job->password_len);
	job->done = done;
	job->done_data = done_data;
	pthread_mutex_lock(&p->mutex);
	if (p->tail != NULL)
		p->tail->next = job;
	else
		p->head = job;
	p->tail = job;
	pthread_cond_signal(&p->cond);
	pthread_mutex_unlock(&p->mutex);
}

static void
pool_destroy(ProtobufCGrpc2PasswordChecker *self)
{
	Pool *p = (Pool *) self;
	unsigned i;

	pthread_mutex_lock(&p->mutex);
	p->stop = true;
	pthread_cond_broadcast(&p->cond);
	pthread_mutex_unlock(&p->mutex);
	for (i = 0; i < p->n_threads; i++)
		pthread_join(p->threads[i], NULL);
	free(p->threads);
	pthread_cond_destroy(&p->cond);
	pthread_mutex_destroy(&p->mutex);
	if (p->io->destroy != NULL)
		p->io->destroy(p->io);
	free(p);
}

static ProtobufCGrpc2PasswordChecker *
pool_new(const ProtobufCGrpc2ThreadedCheckerOptions *options, const char *name,
	 bool (*verify)(void *, const char *, const char *), size_t scratch_size)
{
	ProtobufCGrpc2ThreadedCheckerOptions o;
	Pool *p;
	unsigned i;

	if (protobuf_c_grpc2_options_copy(&o, sizeof o, options) != 0 ||
	    o.io == NULL || o.io->post == NULL)
		return NULL;
	p = calloc(1, sizeof(*p));
	if (p == NULL)
		return NULL;
	p->n_threads = o.n_threads != 0 ? o.n_threads : 2;
	p->threads = calloc(p->n_threads, sizeof(*p->threads));
	if (p->threads == NULL ||
	    pthread_mutex_init(&p->mutex, NULL) != 0) {
		free(p->threads);
		free(p);
		return NULL;
	}
	if (pthread_cond_init(&p->cond, NULL) != 0) {
		pthread_mutex_destroy(&p->mutex);
		free(p->threads);
		free(p);
		return NULL;
	}
	p->base.name = name;
	p->base.check = pool_check;
	p->base.destroy = pool_destroy;
	p->io = o.io;
	p->verify = verify;
	p->scratch_size = scratch_size;
	if (p->io->ref != NULL)
		p->io->ref(p->io);
	for (i = 0; i < p->n_threads; i++)
		if (pthread_create(&p->threads[i], NULL, worker_main, p) != 0)
			break;
	if (i < p->n_threads) {		/* could not start them all */
		p->n_threads = i;
		pool_destroy(&p->base);
		return NULL;
	}
	return &p->base;
}

/* ---- crypt(3) ---- */

#ifdef HAVE_CRYPT
static bool
verify_crypt(void *scratch, const char *password, const char *hashed)
{
	struct crypt_data *data = scratch;
	const char *out;

	if (hashed[0] == '\0' || hashed[0] == '*')
		return false;
	data->initialized = 0;
	out = crypt_r(password, hashed, data);
	/* failures are NULL, or a string starting with '*' */
	if (out == NULL || out[0] == '*')
		return false;
	return equal_const_time(out, hashed);
}
#endif

ProtobufCGrpc2PasswordChecker *
protobuf_c_grpc2_password_checker_new_crypt(
	const ProtobufCGrpc2ThreadedCheckerOptions *options)
{
#ifdef HAVE_CRYPT
	return pool_new(options, "crypt", verify_crypt, sizeof(struct crypt_data));
#else
	(void) options;
	return NULL;
#endif
}

/* ---- libsodium ---- */

#ifdef HAVE_SODIUM
static pthread_once_t sodium_once = PTHREAD_ONCE_INIT;
static int sodium_ok;

static void
sodium_setup(void)
{
	sodium_ok = sodium_init() >= 0;
}

static bool
verify_sodium(void *scratch, const char *password, const char *hashed)
{
	(void) scratch;
	if (strncmp(hashed, "$argon2i", 8) == 0)	/* $argon2i$ and $argon2id$ */
		return crypto_pwhash_str_verify(hashed, password,
						strlen(password)) == 0;
	if (strncmp(hashed, "$7$", 3) == 0)
		return crypto_pwhash_scryptsalsa208sha256_str_verify(
			hashed, password, strlen(password)) == 0;
	return false;
}
#endif

ProtobufCGrpc2PasswordChecker *
protobuf_c_grpc2_password_checker_new_sodium(
	const ProtobufCGrpc2ThreadedCheckerOptions *options)
{
#ifdef HAVE_SODIUM
	pthread_once(&sodium_once, sodium_setup);
	if (!sodium_ok)
		return NULL;
	return pool_new(options, "sodium", verify_sodium, 0);
#else
	(void) options;
	return NULL;
#endif
}
