// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0
//
// Removes the user nwdaf-mtlf and the role mtlfHistoryReader. Run it only after the MTLF no
// longer uses nwdaf-mtlf-mongodb-url (README.md, rollback). Every other user, including nwdaf, is
// left untouched. Environment as role-apply.js, without MTLF_DB_PASSWORD.
const host = process.env.MONGO_HOST;
const rs = process.env.MONGO_RS;
const uri = "mongodb://" + encodeURIComponent(process.env.ROOT_USER) + ":" + encodeURIComponent(process.env.ROOT_PW) +
  "@" + host + "/admin?authSource=admin" + (rs ? "&replicaSet=" + rs : "");
const nwdaf = new Mongo(uri).getDB("nwdaf");
if (nwdaf.getUser("nwdaf-mtlf")) { nwdaf.dropUser("nwdaf-mtlf"); print("user nwdaf-mtlf: dropped"); } else { print("user nwdaf-mtlf: absent"); }
if (nwdaf.getRole("mtlfHistoryReader")) { nwdaf.dropRole("mtlfHistoryReader"); print("role mtlfHistoryReader: dropped"); } else { print("role mtlfHistoryReader: absent"); }
print("users left in nwdaf: " + nwdaf.getUsers().users.map(x => x.user).sort().join(","));
