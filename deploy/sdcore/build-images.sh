#!/bin/bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-License-Identifier: Apache-2.0
#
# build-images.sh [NAME...]: builds the SD-Core NF images with the changes the NWDAF needs, and
# the NWDAF image, into the local Docker store. NAME is any of amf smf ausf udm udr pcf nssf upf
# nwdaf; default all. Each NF is cloned at its SD-Core tag, the patches in nf-patches/<nf>/ are
# applied with git am, and the image is built with the NF's own Dockerfile (the UPF: its pfcp
# target, the agent only). REGISTRY is the image name prefix, default 127.0.0.1:5000/;
# values.yaml uses the same names.
set -euo pipefail

REGISTRY=${REGISTRY-127.0.0.1:5000/}
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

declare -A TAG=(
	[amf]=v3.3.2 [smf]=v4.3.3 [ausf]=v3.1.2 [udm]=v3.1.2
	[udr]=v3.1.2 [pcf]=v3.2.2 [nssf]=v3.1.2 [upf]=v2.6.3
)

names=("$@")
[ ${#names[@]} -gt 0 ] || names=(amf smf ausf udm udr pcf nssf upf nwdaf)

for nf in "${names[@]}"; do
	if [ "$nf" = nwdaf ]; then
		make -C "$HERE/../.." docker-build DOCKER_REGISTRY="$REGISTRY" DOCKER_TAG=0.1.0-dev
		continue
	fi
	tag=${TAG[$nf]:?unknown name $nf}
	src=$WORK/$nf
	git clone -q --depth 1 --branch "$tag" "https://github.com/omec-project/$nf.git" "$src"
	git -C "$src" -c user.name=build -c user.email=build@localhost am -q "$HERE/nf-patches/$nf/"*.patch
	if [ "$nf" = upf ]; then
		image=${REGISTRY}upf-pfcp:rel-${tag#v}-nwdaf
		docker build --target pfcp -t "$image" "$src"
	else
		image=${REGISTRY}5gc-$nf:rel-${tag#v}-nwdaf
		docker build -t "$image" "$src"
	fi
	echo "built $image"
done
