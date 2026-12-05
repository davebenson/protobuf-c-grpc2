#!/bin/sh
# Run t/test-reflection, then have protoc check the descriptor set it wrote
# (it refuses circular imports, unresolved names and the like). Run from the
# build directory, with PROTOC naming protoc.
set -e
d=t/reflection
t/test-reflection $d/protoc.desc $d/ours.desc
${PROTOC:-protoc} --descriptor_set_in=$d/ours.desc \
	--descriptor_set_out=$d/checked.desc pbc_grpc2/rc.deep/p3.proto
