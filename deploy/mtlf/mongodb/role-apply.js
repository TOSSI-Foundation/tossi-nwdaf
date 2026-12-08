// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0
//
// Creates, or brings back to this definition (idempotent), the role mtlfHistoryReader and the
// user nwdaf-mtlf in database nwdaf. The role grants find on nwdaf.agg_series only (MongoDB
// authorises distinct by find): the one-minute aggregates the MTLF trains on, and nothing else.
// The user has that role only.
//
// Passwords come from the environment only (from Secrets, see role-apply-job.yaml), never from a
// file, the command line or this script: ROOT_PW (the database's root password) builds the admin
// connection here, MTLF_DB_PASSWORD is the user's password (at least 24 characters).
// Run with: mongosh --quiet --nodb --file role-apply.js
// Environment: MONGO_HOST (host:port of a replica-set member), MONGO_RS (replica set name, ""
// for a standalone server), ROOT_USER, ROOT_PW, MTLF_DB_PASSWORD.
const host = process.env.MONGO_HOST;
const rs = process.env.MONGO_RS;
const uri = "mongodb://" + encodeURIComponent(process.env.ROOT_USER) + ":" + encodeURIComponent(process.env.ROOT_PW) +
  "@" + host + "/admin?authSource=admin" + (rs ? "&replicaSet=" + rs : "");
const nwdaf = new Mongo(uri).getDB("nwdaf");
print("users in nwdaf before: " + nwdaf.getUsers().users.map(x => x.user).sort().join(","));
const privileges = [{ resource: { db: "nwdaf", collection: "agg_series" }, actions: ["find"] }];
if (nwdaf.getRole("mtlfHistoryReader")) {
  nwdaf.updateRole("mtlfHistoryReader", { privileges: privileges, roles: [] });
  print("role mtlfHistoryReader: updated to the definition");
} else {
  nwdaf.createRole({ role: "mtlfHistoryReader", privileges: privileges, roles: [] });
  print("role mtlfHistoryReader: created");
}
const pw = process.env.MTLF_DB_PASSWORD;
if (!pw || pw.length < 24) { throw new Error("MTLF_DB_PASSWORD missing or shorter than 24 characters"); }
const roles = [{ role: "mtlfHistoryReader", db: "nwdaf" }];
if (nwdaf.getUser("nwdaf-mtlf")) {
  nwdaf.updateUser("nwdaf-mtlf", { pwd: pw, roles: roles });
  print("user nwdaf-mtlf: updated (password from the Secret, roles: mtlfHistoryReader only)");
} else {
  nwdaf.createUser({ user: "nwdaf-mtlf", pwd: pw, roles: roles });
  print("user nwdaf-mtlf: created (roles: mtlfHistoryReader only)");
}
const u = nwdaf.getUser("nwdaf-mtlf", { showPrivileges: true });
print("users in nwdaf after: " + nwdaf.getUsers().users.map(x => x.user).sort().join(","));
print("check: roles " + JSON.stringify(u.roles) + ", privileges " + JSON.stringify(u.inheritedPrivileges));
