// SAR Internal Audit Dashboard — sign-in API (Vercel serverless function).
//
//   GET  /api/mongo?config=1        -> { googleClientId }                 (public; the client ID is not a secret)
//   POST /api/mongo  { dataset: "me" } -> { email, name, picture, role }  (signed in)
//   POST /api/mongo  { dataset: "users" }                          -> { users }   (admin)
//   POST /api/mongo  { dataset: "saveUser", email, name, role, active } -> { ok }  (admin; adds or updates)
//   POST /api/mongo  { dataset: "deleteUser", email }               -> { ok }      (admin)
//   POST /api/mongo  { dataset: "importUsers", users: [{ email, name, role, active }] }
//                    -> { added, updated, skipped: [{ email, reason }] }  (admin; Import CSV, up to 1,000 rows)
//   POST /api/mongo  { dataset: "checklist", company, lob, month? } -> { rows }    (signed in; month "2026-11",
//                                                                                   every month when left out;
//                                                                                   lob "*" = every LOB's rows)
//   POST /api/mongo  { dataset: "saveChecklist", company, lob, month, item, week, status, completedOn, remarks } -> { row }
//                                                                                   (Admin, Strategy or Internal Audit)
//   POST /api/mongo  { dataset: "submitTicket", category, subject, details, page, company } -> { ticket }  (signed in)
//   POST /api/mongo  { dataset: "tickets" }                        -> { tickets }  (admin)
//   POST /api/mongo  { dataset: "saveTicket", no, status }         -> { ok }       (admin)
//
// Audit checklist: collection "checklist" of sar-internal-audit, one document per company, month and
// audit point { company, lob, month, item, week, status, completedOn, remarks, updatedBy, updatedAt }. lob is an
// LOB name as the reports show it (e.g. "Sea Export"); the Status page now saves with lob "" (one status per
// company). week is 0 for the monthly view; the weekly view keeps one document per ISO week of the month, 1–6.
//
// Tickets: collection "tickets" of sar-internal-audit { no, category, subject, details, page, company, status,
// createdBy, createdByName, createdAt, updatedBy, updatedAt }; no counts up from 1.
//
// Who can sign in: the "users" collection of database sar-internal-audit (env AUDIT_URI), one document
// per person { email, name, role: "Admin" | "Strategy" | "Internal Audit" | "Viewer", active }; each sign-in sets lastLoginAt and adds 1 to loginCount. Only active users on the list get in.
// ADMIN_EMAILS always get in as Admin, so the list can't lock everyone out. Without AUDIT_URI the
// old rule applies: anyone on an allowed domain is a Viewer.
// The browser signs in with Google (OAuth client in Google Cloud project sar-group-internal-audit)
// and sends "Authorization: Bearer <Google ID token>" on every call. api/mongo-batch.js uses the
// same check (authenticate) for the data it returns.
// Opened from the SAR Systems Hub instead: api/sso-verify.js checks the Hub's signed launch token and hands
// the browser a session token of this dashboard (signed with a key derived from SSO_SHARED_SECRET, 12 hours),
// sent the same way, "Authorization: Bearer <session token>". The user list decides access either way.
// Environment: GOOGLE_CLIENT_ID (optional, overrides the default below),
//              ALLOWED_DOMAINS (default sarlogisolutions.com, sartransport.com, rtwlogistics.net), ADMIN_EMAILS (comma-separated),
//              AUDIT_URI (cluster holding sar-internal-audit; AUDIT_MONGO_DB renames it).

import crypto from "node:crypto";
import { MongoClient } from "mongodb";

// OAuth Web client "sar-group-internal-audit". Not a secret; GOOGLE_CLIENT_ID overrides it.
export const GOOGLE_CLIENT_ID = process.env.GOOGLE_CLIENT_ID
  || "992681345746-2amabulkf8lff4gjlvvc1gjqaj5r8kgf.apps.googleusercontent.com";

export class HttpError extends Error {
  constructor(status, message, code) { super(message); this.status = status; this.code = code; }
}

const list = (v) => (v || "").split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
const allowedDomains = () => list(process.env.ALLOWED_DOMAINS || "sarlogisolutions.com,sartransport.com,rtwlogistics.net");

// ============================================================ MongoDB (shared with api/mongo-batch.js)
const g = globalThis;
g._auditMongo = g._auditMongo || new Map();   // connection string -> connecting client

/** The database dbName on the cluster in the first of envNames that is set. */
export async function connectDb(envNames, dbName) {
  const envName = envNames.find((n) => process.env[n]) || envNames[0];
  // Forgive common paste slips: spaces or new lines, surrounding quotes, a leading "NAME=".
  const uri = String(process.env[envName] || "").trim()
    .replace(/^[A-Z_]+\s*=\s*/, "").replace(/^["']|["']$/g, "").trim();
  if (!uri) throw new HttpError(500, `${envNames[0]} is not set`);
  if (!/^mongodb(\+srv)?:\/\//.test(uri)) {
    throw new HttpError(500, `${envName} must start with mongodb+srv:// (it starts with "${uri.slice(0, 6)}…").`);
  }
  if (/<\s*(db_)?password\s*>/i.test(uri)) throw new HttpError(500, `${envName} still has the <PASSWORD> placeholder: put the real password in its place.`);
  try {
    return (await openClient(uri)).db(dbName);
  } catch (err) {
    if (!isTransient(err)) throw mongoError(err, envName, dbName);
    console.warn("mongo: connection failed, trying once more:", err.message);
  }
  try {
    return (await openClient(uri)).db(dbName);
  } catch (err) {
    throw mongoError(err, envName, dbName);
  }
}

// The shared client for a connection string. A failed one is dropped, so the next call starts afresh.
function openClient(uri) {
  if (!g._auditMongo.has(uri)) {
    // zlib: records travel compressed. The databases are far from Vercel's servers, so most of a load is transfer time
    const client = new MongoClient(uri, { serverSelectionTimeoutMS: 8000, maxPoolSize: 3, compressors: ["zlib"] });
    const p = client.connect();
    g._auditMongo.set(uri, p);
    p.catch(() => {
      if (g._auditMongo.get(uri) === p) g._auditMongo.delete(uri);
      client.close().catch(() => {});
    });
  }
  return g._auditMongo.get(uri);
}

// Worth a second try: timeouts and dropped sockets. They happen when Vercel pauses the function while a
// connection is still opening. A wrong password or address is not retried.
const isTransient = (err) => !/authentication failed|bad auth|ENOTFOUND|querySrv/i.test(String(err && err.message))
  && (/^Mongo(ServerSelection|Network|NetworkTimeout)Error$/.test(String(err && err.name))
      || /timed out|ECONNRESET|socket/i.test(String(err && err.message)));

// Turns a MongoDB driver error into a message that says what to fix (no secrets in it).
export function mongoError(err, envName, dbName) {
  console.error("mongo:", err);
  // Mask any user:password@ the driver might echo back
  const m = String(err && err.message || "").replace(/\/\/[^/@\s]*@/g, "//***@");
  const name = String(err && err.name || "");
  if (/authentication failed|bad auth/i.test(m)) return new HttpError(500, `Database sign-in failed: check the user name and password in ${envName}.`);
  if (/not authorized on|unauthorized/i.test(m)) return new HttpError(500, `The database user in ${envName} can't use ${dbName}: give it the right role on ${dbName}.`);
  if (/unescaped characters|must be escaped|percent-encoded/i.test(m)) return new HttpError(500, `The password in ${envName} has special characters (@ : / ? # %) that must be URL-encoded, e.g. @ → %40.`);
  if (/Server selection timed out|secureConnect|ENOTFOUND|ECONNREFUSED|querySrv|whitelist/i.test(m)) return new HttpError(500, `Can't reach the database: check the cluster address in ${envName} and that Atlas Network Access allows Vercel (0.0.0.0/0).`);
  if (name === "MongoParseError" || name === "MongoAPIError") return new HttpError(500, `${envName} can't be read: ` + m.slice(0, 200));
  return new HttpError(500, "Database error: " + m.slice(0, 200));
}

// ============================================================ user list
const AUDIT_DB = process.env.AUDIT_MONGO_DB || "sar-internal-audit";
const usersCol = async () => (await connectDb(["AUDIT_URI"], AUDIT_DB)).collection("users");
const isAdminEmail = (e) => list(process.env.ADMIN_EMAILS).includes(e);
const userCache = new Map();   // email -> { doc, at }; a minute, so data calls don't each read the list
const USER_TTL_MS = 60 * 1000;
// Matches the email whatever its case in the list (people may type capitals in Atlas)
const escapeRe = (s) => s.replace(/[.*+?^$()|[\]{}\\]/g, "\\$&");
const emailQuery = (email) => ({ email: { $regex: "^" + escapeRe(email) + "$", $options: "i" } });

async function listedUser(email) {
  const hit = userCache.get(email);
  if (hit && Date.now() - hit.at < USER_TTL_MS) return hit.doc;
  const doc = await (await usersCol()).findOne(emailQuery(email));
  userCache.set(email, { doc, at: Date.now() });
  return doc;
}

// Roles as stored in the list. Strategy, Internal Audit and Viewer see the same data for now; Strategy and
// Internal Audit can also update the Status checklist (neither can change an item once it is Done);
// only Admins manage users.
const ROLES = ["Admin", "Strategy", "Internal Audit", "Viewer"];
const roleName = (v) => ROLES.find((r) => r.toLowerCase() === String(v || "").trim().toLowerCase()) || "Viewer";

/** Name on the user list (or the email when there is none). */
export async function nameFor(email) {
  const e = email.toLowerCase();
  if (!process.env.AUDIT_URI) return e;
  const u = await listedUser(e).catch(() => null);
  return (u && String(u.name || "").trim()) || e;
}

/** "admin" | "strategy" | "internal audit" | "viewer" | null (no access). */
export async function roleFor(email) {
  const e = email.toLowerCase();
  if (isAdminEmail(e)) return "admin";
  if (!process.env.AUDIT_URI) return allowedDomains().includes(e.split("@")[1]) ? "viewer" : null;
  const u = await listedUser(e);
  if (!u || u.active === false) return null;
  return roleName(u.role).toLowerCase();
}

const tokenCache = new Map(); // idToken -> { user, exp }

async function verifyGoogleToken(idToken) {
  const hit = tokenCache.get(idToken);
  if (hit && hit.exp > Date.now()) return hit.user;

  const r = await fetch(`https://oauth2.googleapis.com/tokeninfo?id_token=${encodeURIComponent(idToken)}`);
  if (!r.ok) throw new HttpError(401, "Sign-in expired. Please sign in again.");
  const t = await r.json();
  const expMs = Number(t.exp) * 1000;
  if (t.aud !== GOOGLE_CLIENT_ID || !["accounts.google.com", "https://accounts.google.com"].includes(t.iss)
      || String(t.email_verified) !== "true" || !(expMs > Date.now())) {
    throw new HttpError(401, "Sign-in expired. Please sign in again.");
  }
  const user = { email: t.email.toLowerCase(), name: t.name || t.email, picture: t.picture || "" };
  if (tokenCache.size > 500) tokenCache.clear();
  tokenCache.set(idToken, { user, exp: expMs });
  return user;
}

// ============================================================ Hub sign-in session
// A small HS256 token of this dashboard, made by api/sso-verify.js after the Hub's launch token checks out.
// Its key is derived from SSO_SHARED_SECRET, so a Hub launch token can never pass as a session (and the
// other way round).
const SESSION_ISSUER = "sar-internal-audit";
const SESSION_TTL_S = 12 * 60 * 60;
const b64url = (buf) => Buffer.from(buf).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
const unb64url = (s) => Buffer.from(String(s).replace(/-/g, "+").replace(/_/g, "/"), "base64");
function sessionKey() {
  const secret = process.env.SSO_SHARED_SECRET;
  if (!secret) throw new HttpError(401, "Sign-in expired. Please sign in again.");
  return crypto.createHmac("sha256", secret).update("sar-internal-audit session v1").digest();
}
export function mintSession(email, name) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
  const body = b64url(JSON.stringify({ iss: SESSION_ISSUER, email, name, iat: now, exp: now + SESSION_TTL_S }));
  const sig = b64url(crypto.createHmac("sha256", sessionKey()).update(head + "." + body).digest());
  return head + "." + body + "." + sig;
}
function issuerOf(token) {
  try { return JSON.parse(unb64url(token.split(".")[1]).toString("utf8")).iss || ""; } catch { return ""; }
}
function verifySession(token) {
  const bad = () => new HttpError(401, "Sign-in expired. Please open the dashboard from the Hub again.");
  const [head, body, sig] = token.split(".");
  if (!head || !body || !sig) throw bad();
  const want = crypto.createHmac("sha256", sessionKey()).update(head + "." + body).digest();
  const got = unb64url(sig);
  if (want.length !== got.length || !crypto.timingSafeEqual(want, got)) throw bad();
  let p;
  try { p = JSON.parse(unb64url(body).toString("utf8")); } catch { throw bad(); }
  if (p.iss !== SESSION_ISSUER || !(Number(p.exp) * 1000 > Date.now()) || !p.email) throw bad();
  const email = String(p.email).toLowerCase();
  return { email, name: p.name || email, picture: "" };
}

/** Returns { email, name, picture, role } or throws 401 / 403. */
export async function authenticate(req) {
  const h = req.headers.authorization || "";
  if (!h.startsWith("Bearer ")) throw new HttpError(401, "Not signed in");
  const token = h.slice(7);
  // Same check for both kinds: the user list decides, so removing someone takes effect within a minute
  const user = issuerOf(token) === SESSION_ISSUER ? verifySession(token) : await verifyGoogleToken(token);
  const role = await roleFor(user.email);
  if (!role) throw new HttpError(403, `${user.email} is not on the user list of this dashboard. Ask an Admin to add you.`, "no_access");
  return { ...user, role };
}

export function sendError(res, err) {
  const known = err instanceof HttpError;
  if (!known || err.status >= 500) console.error(err);
  return res.status(known ? err.status : 500).json({ error: known ? err.message : "Server error", code: err.code });
}

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

async function manageUsers(me, body) {
  const col = await usersCol();
  if (body.dataset === "users") {
    const users = await col.find({}, { projection: { _id: 0, email: 1, name: 1, role: 1, active: 1, addedBy: 1, addedAt: 1, updatedAt: 1, lastLoginAt: 1, loginCount: 1 } })
      .sort({ name: 1, email: 1 }).toArray();
    return { users, breakGlass: list(process.env.ADMIN_EMAILS) };
  }
  if (body.dataset === "importUsers") return importUsers(me, body, col);
  const email = String(body.email || "").trim().toLowerCase();
  if (!EMAIL_RE.test(email)) throw new HttpError(400, "Enter a valid email address.");
  if (!allowedDomains().includes(email.split("@")[1])) throw new HttpError(400, `Only ${allowedDomains().join(", ")} accounts can be added.`);
  userCache.delete(email);
  if (body.dataset === "deleteUser") {
    if (email === me.email) throw new HttpError(400, "You can't remove yourself.");
    await col.deleteMany(emailQuery(email));
    return { ok: true };
  }
  const role = roleName(body.role);
  const active = body.active !== false;
  if (email === me.email && (role !== "Admin" || !active)) throw new HttpError(400, "You can't remove your own Admin access.");
  const now = new Date();
  await col.updateOne(
    emailQuery(email),
    { $set: { email, name: String(body.name || "").trim() || email, role, active, updatedAt: now, updatedBy: me.email },
      $setOnInsert: { addedAt: now, addedBy: me.email } },
    { upsert: true },
  );
  return { ok: true };
}

// Import CSV: the same checks as saveUser, row by row. A row whose role isn't one of ROLES is skipped (not made a
// Viewer), your own row is skipped, and a later row for the same email wins. Existing users are updated.
const MAX_IMPORT = 1000;
async function importUsers(me, body, col) {
  const input = Array.isArray(body.users) ? body.users : [];
  if (!input.length) throw new HttpError(400, "The file has no users.");
  if (input.length > MAX_IMPORT) throw new HttpError(400, `Up to ${MAX_IMPORT} users at a time.`);
  const skipped = [], rows = new Map();
  for (const u of input) {
    const email = String(u.email || "").trim().toLowerCase();
    const role = ROLES.find((r) => r.toLowerCase() === String(u.role || "Viewer").trim().toLowerCase());
    if (!EMAIL_RE.test(email)) skipped.push({ email, reason: "Not a valid email" });
    else if (!allowedDomains().includes(email.split("@")[1])) skipped.push({ email, reason: `Only ${allowedDomains().join(", ")} accounts` });
    else if (!role) skipped.push({ email, reason: `Unknown role "${u.role}"` });
    else if (email === me.email) skipped.push({ email, reason: "Your own account isn't changed by an import" });
    else rows.set(email, { email, name: String(u.name || "").trim() || email, role, active: u.active !== false });
  }
  if (!rows.size) return { added: 0, updated: 0, skipped };
  const existing = new Set((await col.find({}, { projection: { _id: 0, email: 1 } }).toArray()).map((d) => String(d.email).toLowerCase()));
  const now = new Date();
  await col.bulkWrite([...rows.values()].map((r) => ({ updateOne: {
    filter: emailQuery(r.email),
    update: { $set: { ...r, updatedAt: now, updatedBy: me.email }, $setOnInsert: { addedAt: now, addedBy: me.email } },
    upsert: true,
  } })), { ordered: false });
  rows.forEach((_, e) => userCache.delete(e));
  const added = [...rows.keys()].filter((e) => !existing.has(e)).length;
  return { added, updated: rows.size - added, skipped };
}

// ============================================================ audit checklist
// The Status grid sets WIP / Issue / Done (Pending = nothing set); the older names are still accepted
const CHECK_STATUSES = ["Pending", "WIP", "Issue", "Done", "In Progress", "Completed", "Not Applicable"];
const COMPANIES = ["STSPL", "STSPL - Ocean", "STSPL - Clearance", "SAR USA", "SAR Canada", "SAR UAE", "SAR Thailand", "SAR Indonesia", "SAR Singapore (FF)"];   // the company tab names
const checklistCol = async () => (await connectDb(["AUDIT_URI"], AUDIT_DB)).collection("checklist");

async function checklist(me, body) {
  const company = String(body.company || "");
  const month = String(body.month || "");
  if (!COMPANIES.includes(company)) throw new HttpError(400, "Unknown company.");
  const lob = String(body.lob || "").trim().slice(0, 60);
  if (lob === "*" && body.dataset !== "checklist") throw new HttpError(400, "Pick an LOB to update.");
  const lobQuery = lob === "*" ? { $nin: ["", null] } : lob || { $in: ["", null] };
  const monthOk = /^\d{4}-(0[1-9]|1[0-2])$/.test(month);
  if (!monthOk && (month || body.dataset !== "checklist")) throw new HttpError(400, "Month must look like 2026-11.");
  const col = await checklistCol();
  const projection = { _id: 0, lob: 1, month: 1, item: 1, week: 1, status: 1, completedOn: 1, remarks: 1, updatedBy: 1, updatedAt: 1 };
  if (body.dataset === "checklist") return { rows: await col.find(month ? { company, lob: lobQuery, month } : { company, lob: lobQuery }, { projection }).toArray() };

  if (!["admin", "strategy", "internal audit"].includes(me.role)) throw new HttpError(403, "Only Admin, Strategy and Internal Audit users can update the checklist.");
  const item = Number(body.item);
  if (!Number.isInteger(item) || item < 1 || item > 500) throw new HttpError(400, "Unknown audit point.");
  const week = Number(body.week) || 0;
  if (!Number.isInteger(week) || week < 0 || week > 6) throw new HttpError(400, "Unknown week.");
  const status = CHECK_STATUSES.includes(body.status) ? body.status : "Pending";
  const completedOn = /^\d{4}-\d{2}-\d{2}$/.test(String(body.completedOn || "")) ? body.completedOn : "";
  const remarks = String(body.remarks || "").trim().slice(0, 1000);
  const row = { item, week, status, completedOn, remarks, updatedBy: me.email, updatedAt: new Date() };
  const filter = { company, lob: lobQuery, month, item, week: week || { $in: [0, null] } };
  // Done is final for Strategy and Internal Audit users: only an Admin can change an item once it is Done
  if (["strategy", "internal audit"].includes(me.role)) {
    const cur = await col.findOne(filter, { projection: { _id: 0, status: 1 } });
    if (cur && ["Done", "Completed"].includes(cur.status) && status !== cur.status)
      throw new HttpError(403, "This item is already Done. Ask an Admin to change it.");
  }
  await col.updateOne(filter, { $set: { company, lob, month, ...row } }, { upsert: true });
  return { row };
}

// ============================================================ tickets
const TICKET_CATEGORIES = ["Data issue", "Bug", "Access", "Feature request", "Other"];
const TICKET_STATUSES = ["Open", "In Progress", "Closed"];
const ticketsCol = async () => (await connectDb(["AUDIT_URI"], AUDIT_DB)).collection("tickets");

async function tickets(me, body) {
  const col = await ticketsCol();
  if (body.dataset === "submitTicket") {
    const subject = String(body.subject || "").trim().slice(0, 200);
    const details = String(body.details || "").trim().slice(0, 4000);
    if (!subject) throw new HttpError(400, "Add a subject.");
    if (!details) throw new HttpError(400, "Describe the issue.");
    const last = await col.find({}, { projection: { _id: 0, no: 1 } }).sort({ no: -1 }).limit(1).toArray();
    const now = new Date();
    const ticket = {
      no: ((last[0] && last[0].no) || 0) + 1,
      category: TICKET_CATEGORIES.includes(body.category) ? body.category : "Other",
      subject, details,
      page: String(body.page || "").slice(0, 100), company: String(body.company || "").slice(0, 40),
      status: "Open", createdBy: me.email, createdByName: me.name || me.email, createdAt: now, updatedAt: now,
    };
    await col.insertOne({ ...ticket });
    return { ticket };
  }
  if (me.role !== "admin") throw new HttpError(403, "Only an Admin can see and update tickets.");
  if (body.dataset === "tickets") return { tickets: await col.find({}, { projection: { _id: 0 } }).sort({ no: -1 }).limit(1000).toArray() };
  const no = Number(body.no);
  if (!Number.isInteger(no) || no < 1) throw new HttpError(400, "Unknown ticket.");
  if (!TICKET_STATUSES.includes(body.status)) throw new HttpError(400, "Unknown status.");
  const r = await col.updateOne({ no }, { $set: { status: body.status, updatedBy: me.email, updatedAt: new Date() } });
  if (!r.matchedCount) throw new HttpError(404, "Ticket not found.");
  return { ok: true };
}

export default async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  if (req.method === "GET" && req.query && req.query.config) {
    if (process.env.AUDIT_URI) usersCol().catch(() => {});   // open the user-list connection before the first sign-in check
    return res.status(200).json({ googleClientId: GOOGLE_CLIENT_ID });
  }
  if (req.method !== "POST") return res.status(405).json({ error: "Method not allowed" });
  try {
    const body = req.body || {};
    const me = await authenticate(req);
    if (body.dataset === "me") {
      if (process.env.AUDIT_URI) {
        (await usersCol()).updateOne(emailQuery(me.email), { $set: { lastLoginAt: new Date() }, $inc: { loginCount: 1 } })
          .catch((err) => console.error("lastLoginAt:", err));
      }
      return res.status(200).json(me);
    }
    if (["users", "saveUser", "deleteUser", "importUsers"].includes(body.dataset)) {
      if (me.role !== "admin") throw new HttpError(403, "Only an Admin can manage users.");
      if (!process.env.AUDIT_URI) throw new HttpError(500, "AUDIT_URI is not set: the user list needs it.");
      return res.status(200).json(await manageUsers(me, body));
    }
    if (["checklist", "saveChecklist"].includes(body.dataset)) {
      if (!process.env.AUDIT_URI) throw new HttpError(500, "AUDIT_URI is not set: the checklist needs it.");
      return res.status(200).json(await checklist(me, body));
    }
    if (["submitTicket", "tickets", "saveTicket"].includes(body.dataset)) {
      if (!process.env.AUDIT_URI) throw new HttpError(500, "AUDIT_URI is not set: tickets need it.");
      return res.status(200).json(await tickets(me, body));
    }
    throw new HttpError(400, "Unknown request");
  } catch (err) {
    return sendError(res, err);
  }
}
