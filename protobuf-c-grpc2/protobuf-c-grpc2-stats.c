/*
 * Per-method call statistics, shared by servers and clients.
 *
 * Counters are only ever added to, by the thread that runs the loop, and are
 * atomic so that any thread may read them. A table keeps one ServiceStats per
 * service descriptor; entries are never moved or freed before the table, so
 * calls keep plain pointers to their method's counters. The table's mutex
 * guards only its list of services (they are added while a server is set up
 * and when a client first hands out a service), never the counters.
 */
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2-internal.h"

struct StatsTable {
	pthread_mutex_t lock;
	ServiceStats **services;
	size_t n_services;
};

StatsTable *
protobuf_c_grpc2__stats_new(void)
{
	StatsTable *t = calloc(1, sizeof(*t));

	if (t == NULL)
		return NULL;
	if (pthread_mutex_init(&t->lock, NULL) != 0) {
		free(t);
		return NULL;
	}
	return t;
}

void
protobuf_c_grpc2__stats_free(StatsTable *t)
{
	size_t i;

	if (t == NULL)
		return;
	for (i = 0; i < t->n_services; i++) {
		free(t->services[i]->methods);
		free(t->services[i]);
	}
	free(t->services);
	pthread_mutex_destroy(&t->lock);
	free(t);
}

ServiceStats *
protobuf_c_grpc2__stats_service(StatsTable *t,
				const ProtobufCServiceDescriptor *d)
{
	ServiceStats *s = NULL, **n;
	size_t i;

	pthread_mutex_lock(&t->lock);
	for (i = 0; i < t->n_services; i++)
		if (t->services[i]->descriptor == d) {
			s = t->services[i];
			goto out;
		}
	s = calloc(1, sizeof(*s));
	if (s == NULL)
		goto out;
	s->descriptor = d;
	s->n_methods = d->n_methods;
	s->methods = calloc(d->n_methods ? d->n_methods : 1, sizeof(*s->methods));
	n = realloc(t->services, (t->n_services + 1) * sizeof(*n));
	if (s->methods == NULL || n == NULL) {
		free(s->methods);
		free(s);
		s = NULL;
		goto out;
	}
	t->services = n;
	n[t->n_services++] = s;
out:
	pthread_mutex_unlock(&t->lock);
	return s;
}

int
protobuf_c_grpc2__stats_foreach(StatsTable *t, ProtobufCGrpc2MethodStatsFn fn,
				void *data)
{
	ProtobufCGrpc2MethodStats *snap;
	size_t total = 0, n = 0, i, j;

	if (fn == NULL)
		return -1;
	pthread_mutex_lock(&t->lock);
	for (i = 0; i < t->n_services; i++)
		total += t->services[i]->n_methods;
	snap = malloc((total ? total : 1) * sizeof(*snap));
	if (snap == NULL) {
		pthread_mutex_unlock(&t->lock);
		return -1;
	}
	for (i = 0; i < t->n_services; i++) {
		const ServiceStats *s = t->services[i];

		for (j = 0; j < s->n_methods; j++) {
			const MethodCounters *mc = &s->methods[j];
			ProtobufCGrpc2MethodStats *o = &snap[n];
			uint64_t completed, started;

			if (s->descriptor->methods[j].name == NULL)
				continue;
			/* completed first: a call is started before it is
			 * completed, so `started` is then at least as new */
			completed = atomic_load(&mc->completed);
			started = atomic_load(&mc->started);
			memset(o, 0, sizeof *o);
			o->struct_size = sizeof *o;
			o->service = s->descriptor;
			o->method = &s->descriptor->methods[j];
			o->completed = completed;
			o->pending = started > completed ? started - completed : 0;
			o->failed = atomic_load(&mc->failed);
			o->inbound = atomic_load(&mc->inbound);
			o->outbound = atomic_load(&mc->outbound);
			n++;
		}
	}
	pthread_mutex_unlock(&t->lock);
	for (i = 0; i < n; i++)		/* outside the lock: fn may call us */
		fn(&snap[i], data);
	free(snap);
	return 0;
}

int
protobuf_c_grpc2_server_foreach_method_stats(const ProtobufCGrpc2Server *server,
					     ProtobufCGrpc2MethodStatsFn fn,
					     void *data)
{
	if (server == NULL)
		return -1;
	return protobuf_c_grpc2__stats_foreach(server->stats, fn, data);
}
