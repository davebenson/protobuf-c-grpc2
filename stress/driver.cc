/*
 * stress: forks a server and N clients, each client keeping a fixed number of
 * requests in flight until it has had a given number of them answered.
 *
 *   usage: stress [-n clients] [-m method] [-p pending] [-r requests]
 *                 [-d duration_ms] [-c echo_messages] [-f addresses.tsv]
 *                 [-S c|cpp] [-C c|cpp] [-P port] [-t seconds]
 *
 *   -n  number of client processes                       (default 1)
 *   -m  noop | spin | delay | echo | lookup | mixed      (default noop)
 *         noop   the server answers at once
 *         spin   the server busy-waits for -d milliseconds, then answers
 *         delay  the server answers after -d milliseconds, from a timer
 *         echo   bidirectional stream: -c request messages, each answered
 *         lookup address book: the request is a name, the response is a
 *                stream of that person's address records, read from the
 *                -f file (the client checks every record and the count)
 *         mixed  rotate through all of the above
 *   -p  requests each client keeps in flight             (default 10)
 *   -r  responses each client waits for before it stops  (default 1000)
 *   -d  duration for spin and delay, in milliseconds     (default 1)
 *   -c  messages per echo call                           (default 4)
 *   -f  address book, tab separated: first_name last_name street city
 *       state zip phone; '#' starts a comment line  (default addresses.tsv
 *       next to this program's sources; needed by lookup and mixed)
 *   -g  C server: tokens of the HTTP/2 flood protection (burst, and per
 *       second); the default is too low for gRPC C++ clients at full speed
 *       (default: the library's)
 *   -S  implementation of the server: c (protobuf-c-grpc2, the default) or
 *       cpp (gRPC C++, if built)
 *   -C  implementation of the clients, the same choice; so -S cpp -C c is the
 *       C client against the C++ server, and the other way around
 *   -P  server port                                      (default 50099)
 *   -t  give up (and kill everything) after this long    (default 120 s)
 *
 * The exit status is nonzero if any call failed or anything went missing.
 * The C implementation (impl-c.c) is linked with one event loop backend, see
 * t/loop-backend.h; the C++ one (impl-cpp.cc) uses gRPC's own threads. This
 * driver forks before either has started anything.
 */
#include <getopt.h>
#include <inttypes.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common.h"

extern "C" const char *test_backend_name(void);	/* the loop backend, t/loop-backend-*.c */

static pid_t *children;
static int n_children;

static void
on_alarm(int sig)
{
	int i;
	(void) sig;
	for (i = 0; i < n_children; i++)
		if (children[i] > 0)
			kill(children[i], SIGKILL);
	(void) !write(2, "stress: timed out\n", 18);
	_exit(2);
}

static void
usage(const char *prog)
{
	fprintf(stderr,
		"usage: %s [-n clients] [-m noop|spin|delay|echo|lookup|mixed]\n"
		"          [-p pending] [-r requests] [-d duration_ms] [-c echo_messages]\n"
		"          [-f addresses.tsv] [-g glitch_limit] [-S c|cpp] [-C c|cpp] [-P port]\n"
		"          [-t seconds]\n", prog);
	exit(2);
}

static long
num_arg(const char *prog, const char *s, long min)
{
	char *end;
	long v = strtol(s, &end, 10);

	if (*s == '\0' || *end != '\0' || v < min)
		usage(prog);
	return v;
}

int
main(int argc, char **argv)
{
	int opt, i, status, failed = 0;
	int ready[2], results[2];
	pid_t server_pid;
	char ready_byte = 0;
	Result total, r;
	int64_t t0, t1;
	double p50_sum = 0;
	uint32_t worst_p99 = 0, worst_max = 0;
	double mean_sum = 0;
	int n_results = 0;

	while ((opt = getopt(argc, argv, "n:m:p:r:d:c:f:g:S:C:P:t:h")) != -1) {
		switch (opt) {
		case 'n': cfg.n_clients = (int) num_arg(argv[0], optarg, 1); break;
		case 'p': cfg.pending = (int) num_arg(argv[0], optarg, 1); break;
		case 'r': cfg.requests = num_arg(argv[0], optarg, 1); break;
		case 'd': cfg.duration_ms = (int) num_arg(argv[0], optarg, 0); break;
		case 'c': cfg.echo_count = (int) num_arg(argv[0], optarg, 0); break;
		case 'f': cfg.book_path = optarg; break;
		case 'g': cfg.glitch_limit = (unsigned long) num_arg(argv[0], optarg, 1); break;
		case 'P': cfg.port = (unsigned) num_arg(argv[0], optarg, 1); break;
		case 't': cfg.timeout_s = (int) num_arg(argv[0], optarg, 1); break;
		case 'S':
		case 'C': {
			int k, found = 0;
			for (k = 0; k < 2; k++)
				if (strcmp(optarg, impl_names[k]) == 0) {
					if (opt == 'S')
						cfg.server_impl = (Impl) k;
					else
						cfg.client_impl = (Impl) k;
					found = 1;
				}
			if (!found)
				usage(argv[0]);
			break;
		}
		case 'm': {
			int k, found = 0;
			for (k = 0; k < N_METHODS; k++)
				if (strcmp(optarg, method_names[k]) == 0) {
					cfg.method = (Method) k;
					found = 1;
				}
			if (!found)
				usage(argv[0]);
			break;
		}
		default: usage(argv[0]);
		}
	}
	if (optind != argc)
		usage(argv[0]);
#ifndef STRESS_HAVE_CPP
	if (cfg.server_impl == IMPL_CPP || cfg.client_impl == IMPL_CPP) {
		fprintf(stderr, "stress: built without gRPC C++ (-S/-C cpp)\n");
		return 2;
	}
#endif
	if (cfg.method == M_LOOKUP || cfg.method == M_MIXED) {
		if (cfg.book_path == NULL)
			cfg.book_path = "stress/addresses.tsv";
		if (load_book(cfg.book_path) != 0)
			return 2;
	}

	children = (pid_t *) calloc((size_t) cfg.n_clients + 1, sizeof(*children));
	if (children == NULL)
		return 1;
	n_children = cfg.n_clients + 1;
	signal(SIGALRM, on_alarm);
	alarm((unsigned) cfg.timeout_s);
	if (pipe(ready) != 0 || pipe(results) != 0) {
		perror("pipe");
		return 1;
	}

	/* the server, then wait until it listens */
	server_pid = fork();
	if (server_pid < 0) {
		perror("fork");
		return 1;
	}
	if (server_pid == 0) {
		close(ready[0]);
		close(results[0]);
		close(results[1]);
#ifdef STRESS_HAVE_CPP
		if (cfg.server_impl == IMPL_CPP)
			run_server_cpp(ready[1]);
#endif
		run_server_c(ready[1]);
	}
	children[0] = server_pid;
	close(ready[1]);
	if (read(ready[0], &ready_byte, 1) != 1 || ready_byte != 'R') {
		kill(server_pid, SIGKILL);
		waitpid(server_pid, NULL, 0);
		return 1;
	}
	close(ready[0]);

	t0 = now_ns();
	for (i = 0; i < cfg.n_clients; i++) {
		pid_t pid = fork();

		if (pid < 0) {
			perror("fork");
			failed = 1;
			break;
		}
		if (pid == 0) {
			close(results[0]);
#ifdef STRESS_HAVE_CPP
			if (cfg.client_impl == IMPL_CPP)
				_exit(run_client_cpp(results[1]));
#endif
			_exit(run_client_c(results[1]));
		}
		children[i + 1] = pid;
	}
	close(results[1]);

	memset(&total, 0, sizeof total);
	while (read(results[0], &r, sizeof r) == (ssize_t) sizeof r) {
		total.completed += r.completed;
		total.errors += r.errors;
		total.replies += r.replies;
		p50_sum += r.p50_us;
		mean_sum += r.mean_us;
		if (r.p99_us > worst_p99)
			worst_p99 = r.p99_us;
		if (r.max_us > worst_max)
			worst_max = r.max_us;
		n_results++;
	}
	for (i = 0; i < cfg.n_clients; i++) {
		if (children[i + 1] > 0 &&
		    waitpid(children[i + 1], &status, 0) > 0 &&
		    !(WIFEXITED(status) && WEXITSTATUS(status) == 0))
			failed = 1;
	}
	t1 = now_ns();
	kill(server_pid, SIGTERM);
	waitpid(server_pid, NULL, 0);
	alarm(0);

	if (n_results != cfg.n_clients)
		failed = 1;
	printf("backend=%s server=%s client=%s method=%s clients=%d pending=%d "
	       "requests/client=%ld duration=%dms\n", test_backend_name(),
	       impl_names[cfg.server_impl], impl_names[cfg.client_impl],
	       method_names[cfg.method], cfg.n_clients, cfg.pending,
	       cfg.requests, cfg.duration_ms);
	printf("  %" PRIu64 " calls in %.2f s: %.0f calls/s, %" PRIu64 " replies, "
	       "%" PRIu64 " errors\n", total.completed, (double) (t1 - t0) / 1e9,
	       (double) total.completed / ((double) (t1 - t0) / 1e9),
	       total.replies, total.errors);
	if (n_results > 0)
		printf("  latency (us): mean %.0f, median %.0f, worst p99 %u, "
		       "max %u\n", mean_sum / n_results, p50_sum / n_results,
		       worst_p99, worst_max);
	puts(failed ? "FAILED" : "ok");
	return failed ? 1 : 0;
}
