// SAR Internal Audit Dashboard — data API (Vercel serverless function), read only.
//
//   POST /api/mongo-batch  { dataset: "canada" | "usa" | "uae" | "indonesia" | "thailand" | "singapore" | "stspl" | "stsplsea" | "stsplccl",
//                         refresh? }  (signed in) -> per-job rows
//     { jobs:    { fields: [jobNo, direction, lob, branch, jobOwner, periodDate, open, finPending, opsPending], rows },
//       evaJobs: { fields: [jobNo, direction, lob, branch, jobOwner, periodDate, unbilledRevenue, unpostedCost,
//                           revFlag, costFlag, opsLocked], rows },   revFlag / costFlag: counted in Revenue Not Billed /
//                           Cost Not Posted; opsLocked: the job's Operation Lock is done (Require Ops Lock switch)
//       dataRefreshedAt: { jobs, estimatedVsActual }, builtAt }
//     The KPI cards and the Branch › Job Owner table are worked out from these rows in the page.
//     refresh: true skips the 5-minute cache.
//   GET  /api/mongo-batch?warm=1  (public, returns nothing) opens the database connections, so the page can
//     wake this function while the sign-in page is showing and the first data call doesn't wait for them.
//   POST /api/mongo-batch  { dataset: "jobDetails",  entity, jobNos }       -> { rows }  job records for a pop-up
//   POST /api/mongo-batch  { dataset: "chargeLines", entity, jobNos, kind } -> { rows }  kind "rev" | "cost": charge lines > 0
//
// SAR Canada — same rules as the SAR Canada Sea Ops dashboard (database sar-ca-ops):
//   • Unbilled Revenue / Unposted Cost: estimatedvsactual charge lines summed per job (jobNo); a job
//     counts when its sum is > 0. Jobs with no direction are left out. Cost uses unpostedCost,
//     falling back to the Canada sheet's unbilledCost. Amounts are in CAD.
//   • Jobs: the ca_ops_* collections. Open = isOpen, else no Operation Lock Date.
// SAR USA — same rules as the SAR USA Sea Ops dashboard (database sar-usa-ops):
//   • Unbilled Revenue / Unposted Cost: usa_ops_etdeta charge lines of Sea / Air / Road Export and
//     Import (lobExportImport), summed per shipment; period = ETD/ETA New. Amounts are in USD.
//   • Jobs: usa_ops_jobs (every LOB). Period = ETD/ETA New › Job Date. Open = no Operation Lock Date.
// STSPL (India, air only for now) — same rules as the SAR India Air Operations dashboard (database
//   sar-in-air-ops): jobs in air_ops_export and air_ops_import, charge lines in air_ops_etdeta, read
//   like SAR USA. Open = no Operation Lock Date and ETD/ETA New + 7 days has passed. Revenue Not
//   Billed = unbilled revenue ≥ 1 and ETD/ETA New more than 3 days ago. Cost Not Posted = unposted
//   cost ≥ 1 and the job is operation-locked. Days count from midnight IST. Amounts are in INR.
// STSPL Ocean — the STSPL air rules, over database sar-in-sea-export-staging (Open = the Sea Export Ops
//   dashboard's Ops Lock Pendency: no Operation Lock Date and the IST calendar day of ETD/ETA New › Job
//   Date + 7 days is today or earlier): jobs in
//   sea_jobs_export and sea_jobs_import (job number = shipmentNo), charge lines in sea_export_etdeta
//   (job number = jobNo; LOB FFWD SEA EXP / IMP read as Sea Export / Import). Amounts are in INR.
// SAR Indonesia — same rules as the SAR Indonesia Sea Ops dashboard (database sar-id-ops):
//   • Jobs: th_ops_export, th_ops_import and id_ops_crosstrade, one record per job (oneCopyPerJob). Direction from
//     the LOB code (FES, FIA…);
//     period = ETA (Import) or ETD, else Job Opened. Open = status not CMP / CLS and ETD (ETA for
//     Import) more than 7 days ago.
//   • Revenue Not Billed: the job has WIP lines with WIP > 0 and its ETD / ETA is more than 3 days
//     ago; amount = those lines' WIP. Cost Not Posted: accrual lines ≠ 0 and ETD / ETA more than
//     7 days ago; amount = their accrual × −1 (accruals are stored negative; shown as positive cost).
//     WIP lines are in th_ops_wip. Amounts are in IDR.
// SAR Thailand — the SAR Thailand Sea Ops dashboard has the same rules as Indonesia (database
//   sar-th-ops; cross trade in th_ops_crosstrade). Amounts are in THB.
// SAR Singapore (FF) — the Singapore ops dashboard is a copy of the Thailand one: the same rules and collection
//   names, in database sar-sg-ops (SINGAPORE_URI, else THAILAND_URI's cluster). Amounts are in SGD.
// Job Profitability (Indonesia / Thailand): GP% = Job Profit ÷ Total Income (recognized + unrecognized revenue
//   + WIP). Job Profit is the job's jobProfit; Total Income is the job's own total (cross trade) or, for export /
//   import jobs that don't carry it, the revenue + WIP of its th_ops_wip lines. Total Expense likewise: the job's
//   own total or its lines' cost + accrual, sent as a positive amount (stored negative; income − expense = profit).
//   Sent as gpIncome / gpExpense / gpProfit.
// Job Profitability (SAR USA, usa_ops_jobs; SAR UAE and STSPL air / ocean, the same fields in their job collections;
//   SAR Canada, ca_ops_* — same fields without the letter): financial lock done → income = Billed Revenue (C), expense =
//   Posted Cost (G); not done → income = max(Provisional Revenue A, Billed Revenue C), expense = max(Provisional Cost E,
//   Posted Cost G). Profit = income − expense; gpBasis says which one was used.
// Financial Lock Pending: Indonesia / Thailand = job status is not CLS; the others = no financial lock date.
// Operation Lock Pending = the job has no lock date.
//
// Environment: CANADA_URI (cluster holding sar-ca-ops), USA_URI (sar-usa-ops), INDONESIA_URI
// (sar-id-ops), THAILAND_URI (sar-th-ops), STSPL_AIR_URI (sar-in-air-ops), STSPL_OCEAN_URI
// (sar-in-sea-export-staging, falling back to STSPL_AIR_URI on the same cluster); the others fall back to CANADA_URI when they are on the
// same cluster. STSPL_CLEARANCE_URI (sar-in-ccl-ops) also falls back to STSPL_AIR_URI. CA_ / USA_ / ID_ / TH_ / STSPL_AIR_ / STSPL_OCEAN_MONGO_DB rename the databases. A read-only Atlas user is enough.

import { authenticate, sendError, HttpError, connectDb, mongoError } from "./mongo.js";

const ENTITIES = {
  canada: { envs: ["CANADA_URI", "CA_MONGO_URI"], db: process.env.CA_MONGO_DB || "sar-ca-ops" },
  usa:    { envs: ["USA_URI", "CANADA_URI", "CA_MONGO_URI"], db: process.env.USA_MONGO_DB || "sar-usa-ops" },
  // SAR UAE (the UAE ops dashboard, a copy of the USA one): falls back to USA_URI when on the same cluster
  uae:    { envs: ["UAE_URI", "USA_URI", "CANADA_URI", "CA_MONGO_URI"], db: process.env.UAE_MONGO_DB || "sar-uae-ops" },
  indonesia: { envs: ["INDONESIA_URI", "CANADA_URI", "CA_MONGO_URI"], db: process.env.ID_MONGO_DB || "sar-id-ops" },
  thailand:  { envs: ["THAILAND_URI", "CANADA_URI", "CA_MONGO_URI"], db: process.env.TH_MONGO_DB || "sar-th-ops" },
  // SAR Singapore (FF): the Singapore ops dashboard is a copy of the Thailand one, over sar-sg-ops
  singapore: { envs: ["SINGAPORE_URI", "THAILAND_URI", "CANADA_URI", "CA_MONGO_URI"], db: process.env.SG_MONGO_DB || "sar-sg-ops" },
  stspl:     { envs: ["STSPL_AIR_URI"], db: process.env.STSPL_AIR_MONGO_DB || "sar-in-air-ops" },
  stsplsea:  { envs: ["STSPL_OCEAN_URI", "STSPL_AIR_URI"], db: process.env.STSPL_OCEAN_MONGO_DB || "sar-in-sea-export-staging" },
  // STSPL Clearance: the STSPL Custom Clearance Ops dashboard (its MONGO_URI), else the STSPL air cluster
  stsplccl:  { envs: ["STSPL_CLEARANCE_URI", "STSPL_AIR_URI"], db: process.env.STSPL_CLEARANCE_MONGO_DB || "sar-in-ccl-ops" },
};
const TTL_MS = 5 * 60 * 1000;

function entityOf(name) {
  const e = ENTITIES[name];
  if (!e) throw new HttpError(400, "Unknown company");
  return e;
}

async function getDb(entity) {
  const e = entityOf(entity);
  return connectDb(e.envs, e.db);
}

const toNum = (v) => { const n = typeof v === "number" ? v : parseFloat(String(v ?? "").replace(/[,\s]/g, "")); return isNaN(n) ? 0 : n; };
const round2 = (n) => Math.round(n * 100) / 100;
const filled = (v) => !(v === undefined || v === null || String(v).trim() === "");
const projectionOf = (fields) => Object.fromEntries([["_id", 0], ...fields.map((f) => [f, 1])]);

const JOB_FIELDS = ["jobNo", "direction", "lob", "branch", "jobOwner", "periodDate", "open", "finPending", "opsPending"];
const EVA_JOB_FIELDS = ["jobNo", "direction", "lob", "branch", "jobOwner", "periodDate", "unbilledRevenue", "unpostedCost",
                        "revFlag", "costFlag", "opsLocked"];
// Canada / USA: a job counts when its summed amount is > 0
const evaRow = (base, rev, cost, locked) => [...base, round2(rev), round2(cost), round2(rev) > 0, round2(cost) > 0, !!locked];
const finPendingOf = (d) => !(filled(d.financialLockDate) || filled(d.financialLock));
const opsPendingOf = (d) => !(filled(d.operationLockDate) || filled(d.operationLock));

// ---------------------------------------------------------------- SAR Canada (sar-ca-ops)

const CA_JOB_COLLECTIONS = ["ca_ops_export", "ca_ops_import", "ca_ops_air_export", "ca_ops_air_import",
                            "ca_ops_road_export", "ca_ops_general"];
const CA_EVA = "estimatedvsactual";
const evaDirection = (lob) => { const u = String(lob || "").toUpperCase(); return /^GEN/.test(u) ? "General" : /EXP/.test(u) ? "Export" : /IMP/.test(u) ? "Import" : ""; };

// One row per estimatedvsactual job, as the Canada dashboard builds them (evaJobSummaries in its
// mongo-batch.js): jobs without a direction are left out, and the period date is Job Date for
// General jobs, otherwise ETD/ETA New › ETD/ETA › Job Date.
const caLineCounts = (e) => !filled(e.financialLockDate) && filled(e.etdEta);
async function canadaEvaJobs(db) {
  const rows = await db.collection(CA_EVA)
    .find({}, { projection: { _id: 0, jobNo: 1, unbilledRevenue: 1, unpostedCost: 1, unbilledCost: 1, lob: 1, lob2: 1, direction: 1,
                              etdEtaNew: 1, etdEta: 1, jobDate: 1, location: 1, jobOwner: 1, salesPerson: 1,
                              operationLock: 1, operationLockDate: 1, financialLockDate: 1 } }).toArray();
  const byJob = new Map();
  for (const e of rows) {
    const job = String(e.jobNo ?? "").trim();
    if (!job) continue;
    let t = byJob.get(job);
    if (!t) {
      t = { rev: 0, cost: 0, lob2: e.lob2 || "", direction: e.direction || evaDirection(e.lob2 || e.lob),
            etdEtaNew: e.etdEtaNew || "", etdEta: e.etdEta || "", jobDate: e.jobDate || "",
            location: e.location || "", jobOwner: e.jobOwner || "", salesPerson: e.salesPerson || "",
            locked: filled(e.operationLock) || filled(e.operationLockDate) };   // caOpsLockDone, on the job's first line
      byJob.set(job, t);
    }
    // Financial Lock done, or no ETD/ETA (Fallback) date → the line has no unbilled revenue and no unposted cost
    if (!caLineCounts(e)) continue;
    t.rev  += toNum(e.unbilledRevenue);
    t.cost += toNum(filled(e.unpostedCost) ? e.unpostedCost : e.unbilledCost);
  }
  // Revenue Not Billed only once the job's period date (ETD/ETA New › ETD/ETA › Job Date; Job Date first for General
  // jobs) is on or before today − 3, Cost Not Posted on or before today − 7 (calendar days in IST; the cut-off day
  // itself counts) — caEtdEtaNewAtLeastDaysAgo in the CA ops dashboard
  const today = istToday();
  const out = { fields: EVA_JOB_FIELDS, rows: [] };
  for (const [job, t] of byJob) {
    if (!t.direction) continue;
    const period = t.direction === "General" ? (t.jobDate || t.etdEtaNew || t.etdEta) : (t.etdEtaNew || t.etdEta || t.jobDate);
    const day = calDay(period);
    const due = (days) => day !== null && day <= today - days * 864e5;
    const [rev, cost] = [round2(t.rev), round2(t.cost)];
    out.rows.push([
      job, t.direction, t.lob2 || (t.direction === "General" ? "GEN" : "SEA " + t.direction.toUpperCase()),
      t.location || "(No Branch)", t.jobOwner || t.salesPerson || "(Unknown)", period,
      rev, cost, rev > 0 && due(3), cost > 0 && due(7), !!t.locked,
    ]);
  }
  return out;
}

// One row per job in the ca_ops_* collections. Same fields the Canada dashboard uses: branch =
// jobBranch › branch › location, owner = operator › jobOwner, period = periodDate › jobDate,
// open = isOpen (else no Operation Lock Date). Direction and LOB fall back to the collection.
const CA_COLLECTION_LOB = { ca_ops_export: ["Export", "SEA EXPORT"], ca_ops_import: ["Import", "SEA IMPORT"],
                            ca_ops_air_export: ["Export", "AIR EXPORT"], ca_ops_air_import: ["Import", "AIR IMPORT"],
                            ca_ops_road_export: ["Export", "ROAD EXPORT"], ca_ops_general: ["General", "GEN"] };

async function canadaJobs(db) {
  const perCollection = await Promise.all(CA_JOB_COLLECTIONS.map((name) => db.collection(name)
    .find({}, { projection: { _id: 0, financialLockDate: 1, financialLock: 1, operationLockDate: 1, operationLock: 1, syncedAt: 1,
                              shipmentId: 1, direction: 1, lob: 1, jobBranch: 1, branch: 1, location: 1, operator: 1, jobOwner: 1,
                              periodDate: 1, jobDate: 1, isOpen: 1, ...gpProjection(CA_GP_FIELDS) } })
    .toArray().then((docs) => docs.map((d) => ({ ...d, _col: name })))));
  const out = { fields: [...JOB_FIELDS, "gpIncome", "gpProfit", "gpExpense", "gpBasis"], rows: [], syncedAt: "" };
  for (const d of perCollection.flat()) {
    if (d.syncedAt && String(d.syncedAt) > out.syncedAt) out.syncedAt = String(d.syncedAt);
    const [colDir, colLob] = CA_COLLECTION_LOB[d._col];
    out.rows.push([
      String(d.shipmentId ?? ""), d.direction || colDir, d.lob || colLob,
      d.jobBranch || d.branch || d.location || "(No Branch)", d.operator || d.jobOwner || "(Unknown)",
      d.periodDate || d.jobDate || "",
      d.isOpen !== undefined ? !!d.isOpen : !filled(d.operationLockDate),
      finPendingOf(d), opsPendingOf(d), ...usaGp(d, CA_GP_FIELDS),
    ]);
  }
  return out;
}

async function canadaData(db) {
  const [jobs, evaJobs, evaLast] = await Promise.all([
    canadaJobs(db), canadaEvaJobs(db),
    db.collection(CA_EVA).find({ syncedAt: { $exists: true } }, { projection: { _id: 0, syncedAt: 1 } })
      .sort({ syncedAt: -1 }).limit(1).toArray(),
  ]);
  const { syncedAt, ...jobRows } = jobs;
  return { jobs: jobRows, evaJobs,
           dataRefreshedAt: { jobs: syncedAt, estimatedVsActual: evaLast[0] ? String(evaLast[0].syncedAt) : "" } };
}

// ---------------------------------------------------------------- SAR USA (sar-usa-ops)

// STSPL air and ocean are laid out like SAR USA (same sync), so they go through the same functions with their own
// collections. jobKey / lineKey: the job number field of the jobs / charge lines (default shipmentId); lobOf
// maps the charge lines' LOB to SEA|AIR|ROAD EXPORT|IMPORT; cur: the suffix of the charge lines' amount fields.
// The page shows STSPL from April 2026 (since in index.html): jobs whose ETD/ETA New is an ISO date before March 2026
// aren't read. Empty dates and dates written another way are still read, and the page decides.
const SINCE_2026_MAR = { etdEtaNew: { $not: /^(19\d\d|20[01]\d|202[0-5])-|^2026-0[12]-/ } };
const US_LIKE = {
  usa:   { jobs: ["usa_ops_jobs"], etdeta: "usa_ops_etdeta", cur: "Usd", gp: true },
  // SAR UAE: the SAR USA rules over uae_ops_jobs / uae_ops_etdeta (sar-uae-ops); line amounts end in Aed
  uae:   { jobs: ["uae_ops_jobs"], etdeta: "uae_ops_etdeta", cur: "Aed", gp: true },
  stspl: { jobs: ["air_ops_export", "air_ops_import"], etdeta: "air_ops_etdeta", air: true, cur: "Inr", gp: true, revDays: 0, where: SINCE_2026_MAR },
  stsplsea: { jobs: ["sea_jobs_export", "sea_jobs_import"], etdeta: "sea_export_etdeta", air: true, cur: "", gp: true, seaOps: true, where: SINCE_2026_MAR,
              jobKey: "shipmentNo", lineKey: "jobNo", lineLob: "lob", openByDay: true,
              lobOf: { "FFWD SEA EXP": "SEA EXPORT", "FFWD SEA IMP": "SEA IMPORT" } },
};
const jobKeyOf = (cfg) => cfg.jobKey || "shipmentId";
const lineKeyOf = (cfg) => cfg.lineKey || "shipmentId";
const lineLobOf = (cfg, e) => { const v = String(e[cfg.lineLob || "lobExportImport"] || "").trim().toUpperCase();
                                 return cfg.lobOf ? cfg.lobOf[v] || v : v; };
// India Air Operations dashboard rules (cfg.air): amounts count from 1, and its day cut-offs run from today's
// midnight in IST
const AIR_MIN = 1;
const IST_MS = 5.5 * 36e5;
const istToday = () => Math.floor((Date.now() + IST_MS) / 864e5) * 864e5 - IST_MS;
const timeOf = (v) => { const t = v ? new Date(v).getTime() : NaN; return isNaN(t) ? null : t; };
const US_LOB_RE = /^(SEA|AIR|ROAD) (EXPORT|IMPORT)$/;
const titleCase = (s) => String(s).toLowerCase().replace(/\b\w/g, (c) => c.toUpperCase());
// Air: Ops Lock Pendency (ETD+7) = not operation-locked and ETD/ETA New + 7 days has passed
const isAirOpen = (d, today) => { const t = timeOf(d.etdEtaNew); return !filled(d.operationLockDate) && t !== null && today >= t + 7 * 864e5; };
// Ocean (isOpsLockPending in the Sea Export Ops dashboard): the IST day of ETD/ETA New › Job Date, + 7 days, is today or before
const istDay = (t) => Math.floor((t + IST_MS) / 864e5) * 864e5 - IST_MS;
// The IST day of a date as the sheets write it: 15-Jun-2026, 15/06/2026 or a timestamp (null when unreadable)
const MON3 = { jan: 0, feb: 1, mar: 2, apr: 3, may: 4, jun: 5, jul: 6, aug: 7, sep: 8, oct: 9, nov: 10, dec: 11 };
function calDay(v) {
  const s = String(v ?? "").trim();
  let m = s.match(/^(\d{1,2})[-\s/]([A-Za-z]{3})[A-Za-z]*[-\s/](\d{2,4})/);
  if (m && MON3[m[2].toLowerCase()] !== undefined) return istDay(Date.UTC(m[3].length === 2 ? 2000 + +m[3] : +m[3], MON3[m[2].toLowerCase()], +m[1]));
  m = s.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
  if (m) return istDay(Date.UTC(+m[3], +m[2] - 1, +m[1]));
  if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return istDay(Date.parse(s));
  const t = timeOf(s);
  return t === null ? null : istDay(t);
}
const isSeaOpen = (d, today) => { const t = timeOf(d.etdEtaNew || d.jobDate); return !filled(d.operationLockDate) && t !== null && today >= istDay(t) + 7 * 864e5; };

// One row per job in usa_ops_jobs, as the USA dashboard reads them: branch = jobBranch › branch ›
// location, owner = operator › jobOwner, period = ETD/ETA New › Job Date, open = no Operation Lock Date.
function readUsJobs(db, cfg) {
  return Promise.all(cfg.jobs.map((name) => db.collection(name)
    .find(cfg.where || {}, { projection: { _id: 0, [jobKeyOf(cfg)]: 1, direction: 1, lob: 1, jobBranch: 1, branch: 1, location: 1, operator: 1,
                              jobOwner: 1, etdEtaNew: 1, jobDate: 1, operationLockDate: 1, operationLock: 1,
                              financialLockDate: 1, financialLock: 1, ...(cfg.gp ? USA_GP_PROJECTION : {}) } }).toArray())).then((a) => a.flat());
}
function usaJobs(cfg, docs) {
  const today = istToday();
  // (STSPL ocean leaves out records with no Shipment No, as the Sea Export Ops dashboard)
  return { fields: cfg.gp ? [...JOB_FIELDS, "gpIncome", "gpProfit", "gpExpense", "gpBasis"] : JOB_FIELDS,
           rows: docs.filter((d) => !cfg.seaOps || filled(d[jobKeyOf(cfg)])).map((d) => {
    const lob = String(d.lob || "").trim().toUpperCase();
    const direction = d.direction || (/EXPORT/.test(lob) ? "Export" : /IMPORT/.test(lob) ? "Import" : titleCase(lob.split(" ").pop() || ""));
    return [
      String(d[jobKeyOf(cfg)] ?? ""), direction, lob,
      // STSPL ocean: branch = Location, owner = Job Owner, as the Sea Export Ops dashboard
      (cfg.seaOps ? d.location : d.jobBranch || d.branch || d.location) || "(No Branch)",
      (cfg.seaOps ? d.jobOwner : d.operator || d.jobOwner) || "(Unknown)",
      d.etdEtaNew || d.jobDate || "",
      cfg.openByDay ? isSeaOpen(d, today) : cfg.air ? isAirOpen(d, today) : !filled(d.operationLockDate), finPendingOf(d), opsPendingOf(d),
      ...(cfg.gp ? usaGp(d) : []),
    ];
  }) };
}
// The GP% fields: A provisional revenue, C billed revenue, D unbilled revenue, E provisional cost, G posted cost,
// H unposted cost
const USA_GP_FIELDS = { A: "provisionalRevenueA", C: "billedRevenueC", D: "unbilledRevenueD=aC", E: "provisionalCostE",
                        G: "postedCostG", H: "unpostedCostH=EG" };
const CA_GP_FIELDS = { A: "provisionalRevenue", C: "billedRevenue", D: "unbilledRevenue", E: "provisionalCost",
                       G: "postedCost", H: "unpostedCost" };
const gpProjection = (f) => Object.fromEntries(Object.values(f).map((k) => [k, 1]));
const USA_GP_PROJECTION = gpProjection(USA_GP_FIELDS);
// [income, profit, expense, basis] for the GP% reports
// FL done: Billed revenue − Posted cost; not done: max(Provisional, Billed) revenue − max(Provisional, Posted) cost
function usaGp(d, f = USA_GP_FIELDS) {
  const locked = !finPendingOf(d);
  const income = locked ? toNum(d[f.C]) : Math.max(toNum(d[f.A]), toNum(d[f.C]));
  const expense = locked ? toNum(d[f.G]) : Math.max(toNum(d[f.E]), toNum(d[f.G]));
  return [round2(income), round2(income - expense), round2(expense),
          locked ? "Billed − Posted (FL done)" : "Provisional / Billed (FL not done)"];
}

// One row per shipment and LOB in usa_ops_etdeta (groupEtdEtaByShipment in the USA dashboard):
// only Sea / Air / Road Export and Import lines; branch = location, owner = jobOwner, period =
// the first line's ETD/ETA New; amounts summed over the shipment's lines.
async function usaEvaJobs(db, cfg) {
  const rows = await db.collection(cfg.etdeta)
    .find({}, { projection: { _id: 0, [lineKeyOf(cfg)]: 1, [cfg.lineLob || "lobExportImport"]: 1, location: 1, jobOwner: 1, etdEtaNew: 1,
                              unbilledRevenue: 1, unpostedCost: 1, operationLockDate: 1, ...(cfg.air ? { charge: 1 } : {}) } }).toArray();
  const byJob = new Map();
  for (const e of rows) {
    const job = String(e[lineKeyOf(cfg)] ?? "").trim();
    const lob = lineLobOf(cfg, e);
    if (!job || !US_LOB_RE.test(lob)) continue;
    const key = job + "\u0001" + lob;
    let t = byJob.get(key);
    if (!t) {
      t = { job, lob, direction: titleCase(lob.split(" ")[1]), location: e.location || "", jobOwner: e.jobOwner || "",
            etdEtaNew: e.etdEtaNew || "", locked: filled(e.operationLockDate), rev: 0, cost: 0,
            commission: false, revNoComm: 0, costNoComm: 0 };   // the sums without commission lines (STSPL air)
      byJob.set(key, t);
    }
    t.rev  += toNum(e.unbilledRevenue);
    t.cost += toNum(e.unpostedCost);
    if (cfg.air && COMMISSION_RE.test(String(e.charge ?? ""))) t.commission = true;
    else { t.revNoComm += toNum(e.unbilledRevenue); t.costNoComm += toNum(e.unpostedCost); }
  }
  // Include Commission switched off (see COMMISSION_RE): "job|LOB" → the figures without commission; the ops lock stays the job's
  const noCommission = cfg.air ? Object.fromEntries([...byJob.values()].filter((t) => t.commission).map((t) =>
    [t.job + "|" + t.lob, [round2(t.revNoComm), round2(t.costNoComm), t.revNoComm >= AIR_MIN, t.costNoComm >= AIR_MIN, t.locked, t.locked]])) : undefined;
  // Air (groupEtdEtaByShipment + _renderEtdEtaFlagged in the India Air dashboard): Billing Pendency =
  // unbilled ≥ 1 and ETD/ETA New before today − revDays (STSPL air: 0 since 18 Nov 2026, so yesterday's jobs
  // count); Pending Cost = unposted ≥ 1, and the first line ops-locked only while the page's
  // Require Ops Lock switch is on (opsLocked; on by default for STSPL)
  const cutRev = istToday() - (cfg.revDays ?? 3) * 864e5;
  return { noCommission, fields: EVA_JOB_FIELDS, rows: [...byJob.values()].map((t) => {
    const base = [t.job, t.direction, t.lob, t.location || "(No Branch)", t.jobOwner || "(Unknown)", t.etdEtaNew];
    // SAR USA (_renderEtdEtaFlagged there, since 16 Nov 2026): Revenue Not Billed = unbilled > 0 and the IST day of
    // ETD/ETA New on or before today − 3; Cost Not Posted = unposted > 0 and on or before today − 7
    if (!cfg.air) {
      const at = timeOf(t.etdEtaNew), due = (days) => at !== null && istDay(at) <= istToday() - days * 864e5;
      const [rev, cost] = [round2(t.rev), round2(t.cost)];
      return [...base, rev, cost, rev > 0 && due(3), cost > 0 && due(7), !!t.locked];
    }
    const etd = timeOf(t.etdEtaNew);
    return [...base, round2(t.rev), round2(t.cost), t.rev >= AIR_MIN && etd !== null && etd < cutRev, t.cost >= AIR_MIN, t.locked];
  }) };
}

// Last refreshed: the _meta push stamps when there are any (SAR USA), else the newest record's _id time.
// STSPL ocean (Billing Pendency / Pending Cost of the Sea Export Ops dashboard, _renderEtdFlagged there): one row
// per job of the job tabs (direction and LOB as the job lists; branch = Location, owner = Job Owner, date = ETD/ETA
// New › Job Date). A job's pending lines are its sea_export_etdeta lines (by Job No.) with unbilled revenue /
// unposted cost > 0; amount = their sum. Revenue is flagged when it has such lines and the IST day of its date is
// on or before today − 3, cost on or before today − 7. Require Ops Lock: one of those lines has an Operation Lock
// Date (opsLocked for revenue, costLocked for cost).
const SEA_EVA_FIELDS = [...EVA_JOB_FIELDS, "costLocked"];
// (only lines with an amount > 0 are read, about 1 in 25; amounts stored as text are read too)
const PENDING_LINES = { $or: ["unbilledRevenue", "unpostedCost"].flatMap((f) => [{ [f]: { $gt: 0 } }, { [f]: { $type: "string" } }]) };
// The page's Include Commission switch (STSPL ocean and air; air has only Commission): Commission, Tank Commission and Tank Agency Commission lines,
// the same names as isCommission in the Sea Export Ops dashboard. evaJobs.noCommission holds,
// for each job with such a pending line, the job's figures without them:
// [revenue, cost, has revenue lines, has cost lines, revenue ops-locked, cost ops-locked]
const COMMISSION_RE = /^\s*(tank\s+(agency\s+)?)?commission(\s+charges?)?\s*$/i;
// job no → its pending lines summed
function sumPendingLines(lines, cfg) {
  const byJob = new Map();
  for (const l of lines) {
    const job = String(l[cfg.lineKey] ?? "").trim();
    if (!job) continue;
    let t = byJob.get(job);
    if (!t) byJob.set(job, t = { rev: 0, cost: 0, revLines: 0, costLines: 0, revLocked: false, costLocked: false });
    const rev = toNum(l.unbilledRevenue), cost = toNum(l.unpostedCost), locked = filled(l.operationLockDate);
    if (rev > 0) { t.rev += rev; t.revLines++; t.revLocked = t.revLocked || locked; }
    if (cost > 0) { t.cost += cost; t.costLines++; t.costLocked = t.costLocked || locked; }
  }
  return byJob;
}
async function seaEvaJobs(db, cfg, jobDocs) {
  const [docs, lines] = await Promise.all([
    jobDocs,
    db.collection(cfg.etdeta).find(PENDING_LINES, { projection: { _id: 0, [cfg.lineKey]: 1, charge: 1, unbilledRevenue: 1, unpostedCost: 1, operationLockDate: 1 } })
      .toArray(),
  ]);
  const byJob = sumPendingLines(lines, cfg);
  const commission = lines.filter((l) => COMMISSION_RE.test(String(l.charge ?? "")));
  const withCommission = new Set(commission.map((l) => String(l[cfg.lineKey] ?? "").trim()));
  const without = sumPendingLines(lines.filter((l) => withCommission.has(String(l[cfg.lineKey] ?? "").trim())
                                                       && !COMMISSION_RE.test(String(l.charge ?? ""))), cfg);
  const noCommission = Object.fromEntries([...withCommission].filter(Boolean).map((job) => {
    const t = without.get(job);
    return [job, t ? [round2(t.rev), round2(t.cost), t.revLines > 0, t.costLines > 0, t.revLocked, t.costLocked] : [0, 0, false, false, false, false]];
  }));
  const today = istToday();
  return { noCommission, fields: SEA_EVA_FIELDS, rows: docs.filter((d) => filled(d[cfg.jobKey])).map((d) => {
    const job = String(d[cfg.jobKey]).trim();
    const lob = String(d.lob || "").trim().toUpperCase();
    const direction = d.direction || (/EXPORT/.test(lob) ? "Export" : /IMPORT/.test(lob) ? "Import" : titleCase(lob.split(" ").pop() || ""));
    const date = d.etdEtaNew || d.jobDate || "", at = timeOf(date);
    const due = (days) => at !== null && istDay(at) <= today - days * 864e5;
    const t = byJob.get(job) || { rev: 0, cost: 0, revLines: 0, costLines: 0, revLocked: false, costLocked: false };
    return [job, direction, lob, d.location || "(No Branch)", d.jobOwner || "(Unknown)", date, round2(t.rev), round2(t.cost),
            t.revLines > 0 && due(3), t.costLines > 0 && due(7), t.revLocked, t.costLocked];
  }) };
}

async function usaData(db, entity) {
  const cfg = US_LIKE[entity];
  const newest = (name) => db.collection(name).find({}, { projection: { _id: 1 } }).sort({ _id: -1 }).limit(1).toArray();
  const jobDocs = readUsJobs(db, cfg);   // STSPL ocean uses the same records for both lists
  const [jobs, evaJobs, stamps, ...latest] = await Promise.all([
    jobDocs.then((docs) => usaJobs(cfg, docs)), cfg.seaOps ? seaEvaJobs(db, cfg, jobDocs) : usaEvaJobs(db, cfg),
    db.collection("_meta").find({ _id: { $in: [...cfg.jobs, cfg.etdeta].map((n) => "lastPush_" + n) } }).toArray(),
    ...[cfg.jobs[0], cfg.etdeta].map(newest),
  ]);
  const iso = (ms) => ms ? new Date(ms).toISOString() : "";
  const at = (name, i) => {
    const s = stamps.find((d) => d._id === "lastPush_" + name);
    const t = s ? new Date(s.updatedAt) : null;
    return t && !isNaN(t) ? t.toISOString() : iso(newestId(latest[i]));
  };
  return { jobs, evaJobs, dataRefreshedAt: { jobs: at(cfg.jobs[0], 0), estimatedVsActual: at(cfg.etdeta, 1) } };
}

// ---------------------------------------------------------------- SAR Indonesia (sar-id-ops) and Thailand (sar-th-ops)

// Both sea ops dashboards share one schema (CargoWise exports); only the cross-trade collection differs.
const SEA_JOB_COLLECTIONS = {
  indonesia: ["th_ops_export", "th_ops_import", "id_ops_crosstrade"],
  thailand:  ["th_ops_export", "th_ops_import", "th_ops_crosstrade"],
  singapore: ["th_ops_export", "th_ops_import", "th_ops_crosstrade"],   // same collection names, database sar-sg-ops
};
const ID_WIP = "th_ops_wip";
const GP_INCOME = "totalIncomeRecognized+unrecognizedRev+wip";   // only the cross-trade collections carry these two
const GP_EXPENSE = "totalExpenseRecognized+unrecognizedCst+acr";
const DAY = 864e5;
const idDirection = (d) => {   // getRecordDirection in the Indonesia dashboard: 2nd letter of the LOB code
  const c = String(d.lob || "").toUpperCase().charAt(1);
  return c === "E" ? "Export" : c === "I" ? "Import" : (d.direction || "");
};
const asDate = (v) => { const d = v ? new Date(v) : null; return d && !isNaN(d) ? d : null; };
const newestId = (docs) => docs.reduce((m, d) => {
  const t = d._id && typeof d._id.getTimestamp === "function" ? d._id.getTimestamp().getTime() : 0;
  return t > m ? t : m;
}, 0);

// One record per job, as the Indonesia / Thailand sea ops dashboards build it (buildCache and
// dropWrongDirectionCopies there):
//   • Cross Trade columns named differently (Job Operator…) are copied to the standard names.
//   • A Cross Trade job that is also in the Export or Import sheet keeps only the Export/Import copy, labelled
//     with the Cross Trade direction; it takes over the Cross Trade copy's income / expense totals for GP%.
//     Indonesia keeps a Cross Trade row whose direction is plain Export / Import; Thailand drops it too.
//   • Exact repeats (same job + LOB + direction) are dropped (the Thailand dashboard keeps them; dropped here too).
//   • A job in both the Export and Import sheets keeps only the copy matching CargoWise's own Direction column.
// docs: the three collections' documents, each list holding every copy of the jobs it has.
const CROSS_TRADE_FIELD_MAP = { jobOperator: "operator", jobSalesRep: "salesRep", jobOpened: "jobOpenedDate" };
function oneCopyPerJob(entity, [expDocs, impDocs, crossDocs]) {
  for (const d of crossDocs)
    for (const [from, to] of Object.entries(CROSS_TRADE_FIELD_MAP)) if (!filled(d[to]) && filled(d[from])) d[to] = d[from];
  const ship = (d) => String(d.shipmentId ?? "").trim().toUpperCase();
  const jobKey = (d) => [d.shipmentId, d.lob, d.direction].map((v) => String(v ?? "").trim().toUpperCase()).join("|");
  const seen = new Set();
  const repeat = (d) => {
    if (!ship(d)) return false;
    const k = jobKey(d);
    if (seen.has(k)) return true;
    seen.add(k);
    return false;
  };
  const twins = new Map(), docs = [];
  for (const d of [...expDocs, ...impDocs]) {
    if (repeat(d)) continue;
    if (ship(d) && !twins.has(ship(d))) twins.set(ship(d), d);
    docs.push(d);
  }
  for (const d of crossDocs) {
    const plain = entity === "indonesia" && /^(export|import)$/i.test(String(d.direction ?? "").trim());
    const twin = !plain && ship(d) && twins.get(ship(d));
    if (twin) {
      if (/^.[EI]/i.test(String(twin.lob ?? ""))) twin.direction = d.direction || "Other/Cross Trade";
      for (const f of [GP_INCOME, GP_EXPENSE]) if (!filled(twin[f]) && filled(d[f])) twin[f] = d[f];
      continue;
    }
    if (!repeat(d)) docs.push(d);
  }
  const dirs = new Map();
  for (const d of docs) if (ship(d)) (dirs.get(ship(d)) || dirs.set(ship(d), new Set()).get(ship(d))).add(idDirection(d));
  return docs.filter((d) => {
    if (!ship(d) || !filled(d.directionCol) || dirs.get(ship(d)).size < 2) return true;
    const col = String(d.directionCol).trim();
    return !((col === "Import" || col === "Export") && col !== idDirection(d));
  });
}
const seaJobDocs = async (db, entity, filter, fields) => oneCopyPerJob(entity, await Promise.all(
  SEA_JOB_COLLECTIONS[entity].map((name) => db.collection(name).find(filter, { projection: projectionOf(
    [...fields, "_id", "shipmentId", "lob", "direction", "directionCol", ...Object.keys(CROSS_TRADE_FIELD_MAP), GP_INCOME, GP_EXPENSE]) }).toArray())));

async function seaOpsData(db, entity) {
  const [jobDocs, wip] = await Promise.all([
    seaJobDocs(db, entity, {}, ["jobBranch", "branch", "operator", "jobOwner", "originEtd", "destinationEta", "jobOpenedDate",
                                "jobStatus", "operationLock", "operationsLockedOn", "financialLock", "financialsLockedOn", "jobProfit"]),
    db.collection(ID_WIP).find({}, { projection: { _id: 1, shipmentId: 1, wip: 1, accrual: 1, revenue: 1, cost: 1 } }).toArray(),
  ]);
  // WIP > 0 lines and accrual ≠ 0 lines per shipment, as renderUnbilledRev / renderUnpostedCost build them
  const byJob = new Map();
  for (const w of wip) {
    const job = String(w.shipmentId ?? "").trim();
    if (!job) continue;
    const t = byJob.get(job) || { wip: 0, wipLines: 0, accrual: 0, accLines: 0, income: 0, expense: 0 };
    const wv = toNum(w.wip), av = toNum(w.accrual);
    t.income += toNum(w.revenue) + wv;   // every line's revenue + WIP: the job's total income
    t.expense += toNum(w.cost) + av;     // and cost + accrual: its total expense (negative)
    if (wv > 0) { t.wip += wv; t.wipLines++; }
    if (av !== 0) { t.accrual += av; t.accLines++; }
    byJob.set(job, t);
  }
  const today = new Date(); today.setHours(0, 0, 0, 0);
  const cut3 = new Date(today - 3 * DAY), cut7 = new Date(today - 7 * DAY);
  const jobs = { fields: [...JOB_FIELDS, "gpIncome", "gpProfit", "gpExpense"], rows: [] }, evaJobs = { fields: EVA_JOB_FIELDS, rows: [] };
  for (const d of jobDocs) {
    const job = String(d.shipmentId ?? "").trim();
    const direction = idDirection(d);
    const imp = direction === "Import";
    const period = (imp ? d.destinationEta : d.originEtd) || d.jobOpenedDate || "";
    const threshold = asDate(imp ? d.destinationEta : d.originEtd);   // thresholdDate()
    const status = String(d.jobStatus || "").trim().toUpperCase();
    const closed = status === "CMP" || status === "CLS";
    const base = [job, direction, String(d.lob || "").toUpperCase(), d.jobBranch || d.branch || "(No Branch)",
                  d.operator || d.jobOwner || "(Unknown)", period];
    const t = byJob.get(job) || { wip: 0, wipLines: 0, accrual: 0, accLines: 0, income: 0, expense: 0 };
    jobs.rows.push([...base, !closed && !!threshold && threshold < cut7,
                    status !== "CLS",   // financial lock not done = job status is not CLS
                    !(filled(d.operationsLockedOn) || filled(d.operationLock)),
                    round2(filled(d[GP_INCOME]) ? toNum(d[GP_INCOME]) : t.income), round2(toNum(d.jobProfit)),
                    round2(-(filled(d[GP_EXPENSE]) ? toNum(d[GP_EXPENSE]) : t.expense))]);
    evaJobs.rows.push([...base, round2(t.wip), round2(-t.accrual),   // accrual is negative: unposted cost = −accrual
                       t.wipLines > 0 && !!threshold && threshold < cut3, t.accLines > 0 && !!threshold && threshold < cut7,
                       filled(d.operationsLockedOn) || filled(d.operationLock)]);
  }
  const iso = (ms) => ms ? new Date(ms).toISOString() : "";
  return { jobs, evaJobs, dataRefreshedAt: { jobs: iso(newestId(jobDocs)), estimatedVsActual: iso(newestId(wip)) } };
}

// ---------------------------------------------------------------- STSPL Clearance (sar-in-ccl-ops)

// Same rules as the STSPL Custom Clearance Ops dashboard. ccl_jobs = one record per job (CCL Import / Export, Air /
// Sea), ccl_eva = Estimated Vs Actual, one record per job with its lines summed. Job Nos restart every financial
// year, so a job is Job No + Job Date (+ direction), and that is its jobNo here ("123|2026-04-05|Export").
//   ATA/ATD (the period date) = the EvA ATA/ATD Fallback › Job Date. Total Jobs Created goes by Job Date instead
//   (jobDate, totalByJobDate in the page).
//   Open Jobs = no Operation Lock Date and ATA/ATD on or before today − 7.
//   Revenue Not Billed = EvA unbilled > 0 and ATA/ATD on or before today − 3; Cost Not Posted = EvA unposted > 0 and
//   on or before today − 7; Require Ops Lock = the EvA record's Operation Lock date.
// The clearance dashboard has no GP report; GP% here follows the other STSPL tabs: financial lock done → Billed
// Revenue − Posted Cost; not done → max(Provisional, Billed) revenue − max(Provisional, Posted) cost. Its database
// has no cost columns on the jobs: Posted Cost = Billed Revenue − Actual Profit (J = C − G), Provisional Cost = the
// EvA estimated cost, so a not-locked job that isn't in EvA has no GP%. Amounts are in INR.
const CCL_JOBS = "ccl_jobs", CCL_EVA = "ccl_eva", CCL_STAMPS = ["Import", "Export", "EvA"];
const CCL_FROM = "2026-04-01";   // the page shows STSPL from April 2026; older jobs aren't sent
const cclDay = (v) => String(v ?? "").slice(0, 10);
const cclKey = (d) => String(d.jobNo ?? "").trim() + "|" + cclDay(d.jobDate);
const cclId = (d) => cclKey(d) + "|" + d.direction;
const cclAta = (d, e) => cclDay(e && e.ataAtdFallback) || cclDay(d.jobDate);
const cclLob = (d) => `${d.mode} ${d.direction}`.toUpperCase();   // "AIR EXPORT", like the other companies
const cclShown = (d) => filled(d.jobNo) && filled(d.jobDate) && /^(Export|Import)$/.test(d.direction) && /^(Air|Sea)$/.test(d.mode);
const localDay = (day) => day ? day + "T00:00:00" : "";   // read as that day in any time zone

const cclPosted = (d) => round2(toNum(d.billedRevenue) - toNum(d.actualProfit));
function cclGp(d, e) {
  const locked = filled(d.finLockDate), billed = toNum(d.billedRevenue), posted = cclPosted(d);
  if (!locked && !e) return [null, null, null, ""];
  const income = locked ? billed : Math.max(toNum(d.provRevenue), billed);
  const expense = locked ? posted : Math.max(toNum(e.estCost), posted);
  return [round2(income), round2(income - expense), round2(expense),
          locked ? "Billed − Posted (FL done)" : "Provisional / Billed (FL not done)"];
}

// Repeated text is sent as a number into dicts[field], which keeps the answer under Vercel's 4.5 MB limit
function withDicts(set, names) {
  const dicts = {};
  for (const name of names) {
    const c = set.fields.indexOf(name), seen = new Map(), list = dicts[name] = [];
    for (const row of set.rows) {
      if (!seen.has(row[c])) { seen.set(row[c], list.length); list.push(row[c]); }
      row[c] = seen.get(row[c]);
    }
  }
  return { ...set, dicts };
}

async function cclRefreshedAt(db) {
  const stamps = await db.collection("_meta").find({ _id: { $in: CCL_STAMPS.map((n) => "lastPush_" + n) } }).toArray();
  return Object.fromEntries(stamps.map((s) => [s._id.slice(9), timeOf(s.updatedAt)]).filter(([, t]) => t !== null));
}

async function cclData(db) {
  const [docs, evas, at] = await Promise.all([
    db.collection(CCL_JOBS).find({}, { projection: projectionOf(["jobNo", "direction", "mode", "jobDate", "opsLockDate", "finLockDate",
      "location", "jobOwner", "provRevenue", "billedRevenue", "actualProfit"]) }).toArray(),
    db.collection(CCL_EVA).find({}, { projection: projectionOf(["jobNo", "jobDate", "ataAtdFallback", "opsLockDate", "unbilledRevenue",
      "unpostedCost", "estCost"]) }).toArray(),
    cclRefreshedAt(db),
  ]);
  if (!docs.length) throw new HttpError(500, "No clearance jobs found. Set STSPL_CLEARANCE_URI to the Custom Clearance dashboard's connection string (its MONGO_URI).");
  const evaOf = new Map(evas.map((e) => [cclKey(e), e]));
  const today = istToday();
  const jobs = { fields: [...JOB_FIELDS, "gpIncome", "gpProfit", "gpExpense", "gpBasis", "jobDate"], rows: [] };
  const evaJobs = { fields: EVA_JOB_FIELDS, rows: [] };
  for (const d of docs) {
    if (!cclShown(d)) continue;
    const e = evaOf.get(cclKey(d)), ata = cclAta(d, e), jobDate = cclDay(d.jobDate);
    if (ata < CCL_FROM && jobDate < CCL_FROM) continue;
    const day = calDay(ata), due = (days) => day !== null && day <= today - days * 864e5;
    const base = [cclId(d), d.direction, cclLob(d), String(d.location || "").trim() || "(No Branch)", String(d.jobOwner || "").trim() || "(Unknown)",
                  localDay(ata)];
    const opsPending = !filled(d.opsLockDate);
    jobs.rows.push([...base, opsPending && due(7), !filled(d.finLockDate), opsPending, ...cclGp(d, e), localDay(jobDate)]);
    const rev = round2(toNum(e && e.unbilledRevenue)), cost = round2(toNum(e && e.unpostedCost));
    evaJobs.rows.push([...base, rev, cost, rev > 0 && due(3), cost > 0 && due(7), !!e && filled(e.opsLockDate)]);
  }
  const iso = (...t) => { const ok = t.filter(Boolean); return ok.length ? new Date(Math.max(...ok)).toISOString() : ""; };
  const text = ["direction", "lob", "branch", "jobOwner"];
  return { jobs: withDicts(jobs, [...text, "gpBasis"]), evaJobs: withDicts(evaJobs, text),
           dataRefreshedAt: { jobs: iso(at.Import, at.Export), estimatedVsActual: iso(at.EvA) } };
}

// Every clearance pop-up lists one row per job: the job's record with its EvA amounts
async function cclDetails(db, ids) {
  const want = new Set(ids), nos = anyOf([...new Set(ids.map((i) => i.split("|")[0]))]);
  const [docs, evas] = await Promise.all([
    db.collection(CCL_JOBS).find({ jobNo: nos }, { projection: projectionOf(["jobNo", "direction", "mode", "jobDate", "opsLockDate", "finLockDate",
      "location", "customHouse", "customer", "jobOwner", "beSbNo", "beSbDate", "masterNo", "houseNo", "provRevenue", "billedRevenue", "actualProfit"]) }).toArray(),
    db.collection(CCL_EVA).find({ jobNo: nos }, { projection: projectionOf(["jobNo", "jobDate", "ataAtdFallback", "opsLockDate", "finLockDate",
      "organization", "receivableFrom", "payableTo", "estRevenue", "bookedRevenue", "unbilledRevenue", "estCost", "bookedCost", "unpostedCost"]) }).toArray(),
  ]);
  const evaOf = new Map(evas.map((e) => [cclKey(e), e]));
  return { rows: docs.filter((d) => want.has(cclId(d))).map((d) => {
    const { jobNo, jobDate, ataAtdFallback, opsLockDate, finLockDate, ...amounts } = evaOf.get(cclKey(d)) || {};
    return { ...amounts, ...d, shipmentId: cclId(d), postedCost: cclPosted(d), jobNo: String(d.jobNo).trim(), lob: titleCase(cclLob(d)),
             jobDate: localDay(cclDay(d.jobDate)), etdEtaNew: localDay(cclAta(d, { ataAtdFallback })),
             opsLockDate: localDay(cclDay(d.opsLockDate)), finLockDate: localDay(cclDay(d.finLockDate)),
             evaOpsLock: localDay(cclDay(opsLockDate)), evaFinLock: localDay(cclDay(finLockDate)) };
  }) };
}

// ---------------------------------------------------------------- pop-up details

// Detail rows for the pop-ups, fetched only when one is opened (same columns as each ops dashboard's
// drill-downs): jobDetails = the job records, chargeLines = charge lines with a positive unbilled
// revenue / unposted cost.
const JOB_DETAIL_FIELDS = ["shipmentId", "etdEtaNew", "periodDate", "location", "jobBranch", "branch", "jobOwner", "operator",
  "salesPerson", "customer", "cargoType", "etdLoadingPort", "etaDischarge", "jobDate", "loadingPort", "originPortCountry",
  "dischargePort", "destinationCountry", "houseNo", "consolNo", "carrierNumber", "carrier", "masterNo", "consignee", "shipper",
  "toiIncoTerms", "lob", "direction",
  // SAR Canada / SAR USA GP% pop-ups
  "provisionalRevenue", "billedRevenue", "unbilledRevenue", "provisionalCost", "postedCost", "unpostedCost",
  "provisionalProfit", "actualProfit",
  "provisionalRevenueA", "billedRevenueC", "unbilledRevenueD=aC", "provisionalCostE", "postedCostG", "unpostedCostH=EG",
  "provisionalProfitI=aE", "actualProfitJ=cG"];
const CA_CHARGE_FIELDS = ["jobNo", "lob", "lob2", "etdEtaNew", "etdEta", "charge", "unbilledRevenue", "unpostedCost", "unbilledCost",
  "jobDate", "receivableFrom", "payableTo", "organization", "jobOwner", "salesPerson", "location", "operationLockDate",
  "estimatedRevenue", "bookedRevenue", "actualRevenue", "estimatedCost", "bookedCost", "actualCost", "estimatedProfit",
  "actualProfit", "financialLockDate"];
const US_CHARGE_FIELDS = ["shipmentId", "lob", "lobExportImport", "etdEtaNew", "charge", "unbilledRevenue", "unpostedCost",
  "jobDate", "organization", "jobOwner", "location", "operationLockDate", "estimatedRevenueUsd", "bookedRevenueUsd",
  "actualRevenueUsd", "estimatedCostUsd", "bookedCostUsd", "actualCostUsd", "estimatedProfitUsd", "actualProfitUsd",
  "financialLockDate", "receivableFrom", "payableTo"];
const ID_JOB_DETAIL_FIELDS = ["shipmentId", "jobStatus", "jobBranch", "jobDept", "operator", "salesRep", "localClientName", "mode",
  "direction", "lob", "originEtd", "destinationEta", "jobOpenedDate", "origin", "originCtry", "destination", "destCtry", "houseRef",
  "consolId", "vessel", "carrierName", "mblNumber", "containerNo", "consigneeName", "consignorName", "incoterm"];
const ID_WIP_FIELDS = ["shipmentId", "chargeCode", "wip", "revenue", "accrual", "invoiceNumber", "recognized", "chargeType", "cost",
  "lob", "etdEta", "etd", "eta", "localRef", "trans", "cont", "jobBranch", "jobDept", "jobStatus", "localClient", "operator"];
const MAX_DETAIL_JOBS = 5000;

function jobIds(body) {
  const raw = (Array.isArray(body.jobNos) ? body.jobNos : []).map((j) => String(j ?? ""));
  const ids = [...new Set(raw.map((j) => j.trim()).filter(Boolean))];
  if (ids.length > MAX_DETAIL_JOBS) throw new HttpError(400, `Too many jobs (${ids.length}); narrow the months or LOB.`);
  // a job number stored with spaces around it is matched as it is stored too
  return [...new Set([...ids, ...raw.filter((j) => j.trim() && j !== j.trim())])];
}
// Job numbers may be stored as text or as numbers: match both
const anyOf = (ids) => ({ $in: [...ids, ...ids.filter((j) => /^\d+$/.test(j)).map(Number)] });

async function jobDetails(db, entity, body) {
  const ids = jobIds(body);
  if (!ids.length) return { rows: [] };
  if (entity === "stsplccl") return cclDetails(db, ids);
  const cfg = US_LIKE[entity] || {}, key = jobKeyOf(cfg);
  const names = cfg.jobs || SEA_JOB_COLLECTIONS[entity] || CA_JOB_COLLECTIONS;
  const fields = SEA_JOB_COLLECTIONS[entity] ? ID_JOB_DETAIL_FIELDS : [...JOB_DETAIL_FIELDS, key];
  const rows = SEA_JOB_COLLECTIONS[entity]
    ? (await seaJobDocs(db, entity, { shipmentId: anyOf(ids) }, fields)).map(({ _id, directionCol, jobOperator, jobSalesRep, jobOpened,
                                                                                  [GP_INCOME]: gi, [GP_EXPENSE]: ge, ...r }) => r)
    : (await Promise.all(names.map((name) => db.collection(name)
      .find({ [key]: anyOf(ids) }, { projection: projectionOf(fields) }).toArray()))).flat();
  if (key !== "shipmentId") for (const r of rows) r.shipmentId = r[key];
  return { rows };
}

async function chargeLines(db, entity, body) {
  const ids = jobIds(body);
  if (!ids.length) return { rows: [] };
  const cost = body.kind === "cost";
  if (SEA_JOB_COLLECTIONS[entity]) {
    const filter = { shipmentId: anyOf(ids), ...(cost ? { accrual: { $nin: [0, null, ""] } } : { wip: { $gt: 0 } }) };
    const rows = await db.collection(ID_WIP).find(filter, { projection: projectionOf(ID_WIP_FIELDS) }).toArray();
    // Cost Not Posted shows the accrual × −1, matching the card and table
    if (cost) for (const w of rows) if (filled(w.accrual)) w.accrual = -toNum(w.accrual);
    return { rows };
  }
  if (US_LIKE[entity]) {
    const cfg = US_LIKE[entity];
    // STSPL ocean: the job's lines with an amount > 0, whatever their LOB (Sea Export Ops dashboard)
    const filter = cfg.seaOps ? { [lineKeyOf(cfg)]: anyOf(ids), [cost ? "unpostedCost" : "unbilledRevenue"]: { $gt: 0 } } : { [lineKeyOf(cfg)]: anyOf(ids),
                     ...(cfg.lobOf ? { [cfg.lineLob]: { $in: Object.keys(cfg.lobOf) } }
                                   : { lobExportImport: { $regex: US_LOB_RE.source, $options: "i" } }),
                     [cost ? "unpostedCost" : "unbilledRevenue"]: cfg.air ? { $gte: AIR_MIN } : { $gt: 0 } };
    if (body.noCommission) filter.charge = { $not: COMMISSION_RE };   // Include Commission switched off
    const fields = [...US_CHARGE_FIELDS.map((f) => f.replace(/Usd$/, cfg.cur)), lineKeyOf(cfg)];
    return { rows: await db.collection(cfg.etdeta).find(filter, { projection: projectionOf(fields) }).toArray() };
  }
  const filter = cost
    ? { jobNo: anyOf(ids), $or: [{ unpostedCost: { $gt: 0 } }, { unbilledCost: { $gt: 0 } }] }
    : { jobNo: anyOf(ids), unbilledRevenue: { $gt: 0 } };
  const rows = (await db.collection(CA_EVA).find(filter, { projection: projectionOf(CA_CHARGE_FIELDS) }).toArray())
    .filter(caLineCounts);   // Financial Lock done, or no ETD/ETA (Fallback) date → not unbilled / unposted
  for (const c of rows) {
    // Canada sheet naming: unbilledCost is the unposted cost
    if (!filled(c.unpostedCost)) c.unpostedCost = c.unbilledCost;
  }
  return { rows };
}

// ---------------------------------------------------------------- last refreshed (api/last-updated.js)

// When fresh data last arrived, from the same sources as each company's "Refreshed at": Canada = the newest
// syncedAt; SAR USA / STSPL = the _meta push stamps, else the newest record; Indonesia / Thailand = the newest
// record (its _id time). Only the newest document of each collection is read.
async function entityRefreshedAt(entity) {
  const db = await getDb(entity);
  const idTime = async (name) => {
    const d = await db.collection(name).find({}, { projection: { _id: 1 } }).sort({ _id: -1 }).limit(1).next();
    return d && d._id && typeof d._id.getTimestamp === "function" ? d._id.getTimestamp().getTime() : null;
  };
  const timeOf = (v) => { const t = new Date(v).getTime(); return isNaN(t) ? null : t; };
  let times;
  if (entity === "stsplccl") {
    times = Object.values(await cclRefreshedAt(db));
  } else if (entity === "canada") {
    times = await Promise.all([...CA_JOB_COLLECTIONS, CA_EVA].map(async (name) => {
      const d = await db.collection(name).find({ syncedAt: { $exists: true } }, { projection: { _id: 0, syncedAt: 1 } })
        .sort({ syncedAt: -1 }).limit(1).next();
      return d ? timeOf(String(d.syncedAt)) : null;
    }));
  } else if (US_LIKE[entity]) {
    const cfg = US_LIKE[entity], names = [...cfg.jobs, cfg.etdeta];
    const stamps = await db.collection("_meta").find({ _id: { $in: names.map((n) => "lastPush_" + n) } }).toArray();
    times = await Promise.all(names.map((name) => {
      const st = stamps.find((d) => d._id === "lastPush_" + name);
      const t = st ? timeOf(st.updatedAt) : null;
      return t !== null ? t : idTime(name);
    }));
  } else {
    times = await Promise.all([...SEA_JOB_COLLECTIONS[entity], ID_WIP].map(idTime));
  }
  const ok = times.filter((t) => t !== null);
  return ok.length ? Math.max(...ok) : null;
}

/**
 * ISO time of the newest data across every company whose database is set up, or null, and whether every
 * company answered. The Hub waits 5 seconds at most, and a cold start has to open every connection first, so
 * after waitMs this answers with the companies that have replied (complete: false) instead of waiting for all.
 */
export async function lastRefreshedAt(waitMs = Infinity) {
  const names = Object.keys(ENTITIES).filter((n) => ENTITIES[n].envs.some((v) => process.env[v]));
  const times = [];
  let settled = 0;
  const all = Promise.all(names.map((n) => entityRefreshedAt(n)
    .then((t) => { if (t !== null) times.push(t); })
    .catch((err) => console.error("last-updated " + n + ":", err && err.message))
    .finally(() => { settled++; })));
  let timer;
  const deadline = new Promise((resolve) => { timer = setTimeout(resolve, waitMs); });
  await Promise.race([all, deadline]);
  clearTimeout(timer);
  // Nothing in yet at the deadline: wait for the first answer rather than report nothing
  if (!times.length && settled < names.length) {
    await Promise.race([all, new Promise((resolve) => { const i = setInterval(() => { if (times.length) { clearInterval(i); resolve(); } }, 50); all.finally(() => clearInterval(i)); })]);
  }
  return { value: times.length ? new Date(Math.max(...times)).toISOString() : null, complete: settled === names.length };
}

// ---------------------------------------------------------------- handler

const cache = new Map();   // entity -> { payload, at }
const building = new Map();   // entity -> the load in progress. Requests that arrive meanwhile wait for it, so a retry
                              // after the Hub's 25-second limit gets that result instead of starting over.
async function readEntity(entity, db) {
  const data = entity === "stsplccl" ? await cclData(db) : US_LIKE[entity] ? await usaData(db, entity) : SEA_JOB_COLLECTIONS[entity] ? await seaOpsData(db, entity) : await canadaData(db);
  const payload = { ...data, builtAt: new Date().toISOString() };
  cache.set(entity, { payload, at: Date.now() });
  return payload;
}
function buildOnce(entity, db) {
  if (!building.has(entity)) {
    const p = readEntity(entity, db).finally(() => building.delete(entity));
    building.set(entity, p);
  }
  return building.get(entity);
}

export default async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  if (req.method === "GET" && req.query && req.query.warm) {
    const conns = Object.keys(ENTITIES).filter((n) => ENTITIES[n].envs.some((v) => process.env[v])).map(getDb);
    if (process.env.AUDIT_URI) conns.push(connectDb(["AUDIT_URI"], "sar-internal-audit"));   // the user list, read by every sign-in check
    await Promise.allSettled(conns);
    return res.status(204).end();
  }
  if (req.method !== "POST") return res.status(405).json({ error: "Method not allowed" });
  const body = req.body || {};
  const entity = ENTITIES[body.dataset] ? body.dataset : (body.entity || "canada");
  try {
    entityOf(entity);
    const dbP = getDb(entity);   // connect while the sign-in is checked; nothing is read before it passes
    dbP.catch(() => {});
    await authenticate(req);
    if (body.dataset === "jobDetails") return res.status(200).json(await jobDetails(await dbP, entity, body));
    if (body.dataset === "chargeLines") return res.status(200).json(await chargeLines(await dbP, entity, body));
    if (!ENTITIES[body.dataset]) throw new HttpError(400, "Unknown dataset");
    const hit = cache.get(entity);
    const fresh = !body.refresh && hit && Date.now() - hit.at <= TTL_MS;
    return res.status(200).json(fresh ? hit.payload : await buildOnce(entity, await dbP));
  } catch (err) {
    const e = ENTITIES[entity];
    const envName = e ? (e.envs.find((n) => process.env[n]) || e.envs[0]) : "the connection string";
    return sendError(res, err instanceof HttpError ? err : mongoError(err, envName, e ? e.db : ""));
  }
}

