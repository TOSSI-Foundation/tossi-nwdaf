// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0
//
// Read-only check of the user nwdaf-mtlf, as the MTLF connects: it authenticates, reads
// agg_series (find, distinct), and is denied (code 13, Unauthorized) every write and every read
// elsewhere. The write attempts are refused by authorisation before they reach any data.
// Run with: mongosh --quiet --nodb --file role-verify.js (exit status 1 when a check fails).
// Environment: MONGO_HOST, MONGO_RS ("" for a standalone server), MTLF_DB_PASSWORD.
const rs = process.env.MONGO_RS;
const uri = "mongodb://nwdaf-mtlf:" + encodeURIComponent(process.env.MTLF_DB_PASSWORD) + "@" + process.env.MONGO_HOST +
  "/nwdaf?authSource=nwdaf" + (rs ? "&replicaSet=" + rs : "");
const db = new Mongo(uri).getDB("nwdaf");
let ok = true;
function expect(name, fn, code) {
  try {
    const r = fn();
    if (code) { ok = false; print("FAIL " + name + ": allowed"); } else { print("PASS " + name + ": " + r); }
  } catch (e) {
    if (code && e.code === code) { print("PASS " + name + ": denied " + e.code); } else { ok = false; print("FAIL " + name + ": " + e.code + " " + e.codeName); }
  }
}
expect("find agg_series", () => "count " + db.agg_series.countDocuments({}));
expect("distinct agg_series", () => "values " + db.agg_series.distinct("series").length);
expect("insert agg_series", () => db.agg_series.insertOne({ verify: 1 }), 13);
expect("update agg_series", () => db.agg_series.updateOne({}, { $set: { verify: 1 } }), 13);
expect("find sb_subscriptions", () => db.sb_subscriptions.findOne(), 13);
expect("find prediction_accuracy", () => db.prediction_accuracy.findOne(), 13);
expect("listCollections", () => db.getCollectionNames(), 13);
expect("create a collection", () => db.createCollection("mtlf_verify"), 13);
const status = db.runCommand({ connectionStatus: 1, showPrivileges: true }).authInfo;
const privs = JSON.stringify(status.authenticatedUserPrivileges);
const want = JSON.stringify([{ resource: { db: "nwdaf", collection: "agg_series" }, actions: ["find"] }]);
if (privs === want) { print("PASS privileges: " + privs); } else { ok = false; print("FAIL privileges: " + privs + ", want " + want); }
print(ok ? "ALL PASS" : "SOME FAILED");
if (!ok) { quit(1); }
