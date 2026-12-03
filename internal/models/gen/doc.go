// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package gen holds Go types generated from the pinned 3GPP Rel-18 OpenAPI files.
//
// The generated file (models.gen.go) is a build artifact: it is derived from
// 3GPP-copyrighted YAMLs, so it is git-ignored and recreated by "make generate".
package gen

//go:generate go -C ../../../tools run ./apibundle -config ../api/codegen/operations.yaml -yaml-dir ../api/3gpp/rel-18/yaml -out ../build/apibundle/bundle.yaml -renames ../api/codegen/RENAMES.md
//go:generate go -C ../../../tools tool oapi-codegen -config ../api/codegen/oapi-codegen.yaml -o ../internal/models/gen/models.gen.go ../build/apibundle/bundle.yaml
