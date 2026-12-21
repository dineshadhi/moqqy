// Call statistics: what a stats view shows about the relay connection,
// what you send and what you receive from each person. Room.getStats()
// gathers the numbers; this file turns counters into rates and finds the
// relay's location.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

/**
 * Cities of Cloudflare data centers, by the airport code Cloudflare names
 * them with. A code that is not here is shown on its own.
 */
export const COLO_CITIES = Object.freeze({
  // Asia and Oceania
  AMD: "Ahmedabad", BLR: "Bengaluru", BOM: "Mumbai", CCU: "Kolkata", COK: "Kochi", DEL: "New Delhi",
  HYD: "Hyderabad", IXC: "Chandigarh", JAI: "Jaipur", LKO: "Lucknow", MAA: "Chennai", NAG: "Nagpur",
  PAT: "Patna", BBI: "Bhubaneswar", CMB: "Colombo", DAC: "Dhaka", KTM: "Kathmandu", ISB: "Islamabad",
  KHI: "Karachi", LHE: "Lahore", MLE: "Malé", SIN: "Singapore", KUL: "Kuala Lumpur", JHB: "Johor Bahru",
  BKK: "Bangkok", CNX: "Chiang Mai", HAN: "Hanoi", SGN: "Ho Chi Minh City", PNH: "Phnom Penh",
  VTE: "Vientiane", RGN: "Yangon", MNL: "Manila", CEB: "Cebu", CGK: "Jakarta", DPS: "Denpasar",
  SUB: "Surabaya", HKG: "Hong Kong", MFM: "Macau", TPE: "Taipei", KHH: "Kaohsiung", NRT: "Tokyo",
  HND: "Tokyo", KIX: "Osaka", FUK: "Fukuoka", OKA: "Naha", ICN: "Seoul", ULN: "Ulaanbaatar",
  PEK: "Beijing", PVG: "Shanghai", SHA: "Shanghai", CAN: "Guangzhou", SZX: "Shenzhen", CTU: "Chengdu",
  SYD: "Sydney", MEL: "Melbourne", BNE: "Brisbane", PER: "Perth", ADL: "Adelaide", CBR: "Canberra",
  HBA: "Hobart", AKL: "Auckland", CHC: "Christchurch", NOU: "Nouméa", NAN: "Nadi", GUM: "Guam",
  // Middle East and Central Asia
  DXB: "Dubai", AUH: "Abu Dhabi", DOH: "Doha", BAH: "Manama", KWI: "Kuwait City", MCT: "Muscat",
  RUH: "Riyadh", JED: "Jeddah", DMM: "Dammam", AMM: "Amman", BEY: "Beirut", TLV: "Tel Aviv",
  BGW: "Baghdad", EBL: "Erbil", IKA: "Tehran", TBS: "Tbilisi", EVN: "Yerevan", GYD: "Baku",
  ALA: "Almaty", NQZ: "Astana", TAS: "Tashkent", FRU: "Bishkek",
  // Europe
  LHR: "London", MAN: "Manchester", EDI: "Edinburgh", DUB: "Dublin", ORK: "Cork", CDG: "Paris",
  MRS: "Marseille", LYS: "Lyon", BOD: "Bordeaux", AMS: "Amsterdam", BRU: "Brussels", LUX: "Luxembourg",
  FRA: "Frankfurt", DUS: "Düsseldorf", HAM: "Hamburg", MUC: "Munich", STR: "Stuttgart", TXL: "Berlin",
  BER: "Berlin", ZRH: "Zurich", GVA: "Geneva", VIE: "Vienna", PRG: "Prague", BTS: "Bratislava",
  BUD: "Budapest", WAW: "Warsaw", KRK: "Kraków", CPH: "Copenhagen", OSL: "Oslo", ARN: "Stockholm",
  GOT: "Gothenburg", HEL: "Helsinki", TLL: "Tallinn", RIX: "Riga", VNO: "Vilnius", KEF: "Reykjavík",
  MAD: "Madrid", BCN: "Barcelona", LIS: "Lisbon", OPO: "Porto", MXP: "Milan", FCO: "Rome",
  PMO: "Palermo", ATH: "Athens", SKG: "Thessaloniki", SOF: "Sofia", OTP: "Bucharest", BEG: "Belgrade",
  ZAG: "Zagreb", LJU: "Ljubljana", SKP: "Skopje", TIA: "Tirana", SJJ: "Sarajevo", KIV: "Chișinău",
  KBP: "Kyiv", LED: "Saint Petersburg", DME: "Moscow", SVX: "Yekaterinburg", IST: "Istanbul",
  ADB: "Izmir", LCA: "Larnaca", MLA: "Malta",
  // Africa
  JNB: "Johannesburg", CPT: "Cape Town", DUR: "Durban", LOS: "Lagos", ABV: "Abuja", ACC: "Accra",
  NBO: "Nairobi", MBA: "Mombasa", DAR: "Dar es Salaam", EBB: "Kampala", KGL: "Kigali",
  ADD: "Addis Ababa", CAI: "Cairo", ALG: "Algiers", TUN: "Tunis", CMN: "Casablanca", RBA: "Rabat",
  DKR: "Dakar", ABJ: "Abidjan", LAD: "Luanda", MPM: "Maputo", HRE: "Harare", LUN: "Lusaka",
  GBE: "Gaborone", WDH: "Windhoek", MRU: "Port Louis", TNR: "Antananarivo", DJI: "Djibouti",
  // North America
  ATL: "Atlanta", BOS: "Boston", BUF: "Buffalo", CLT: "Charlotte", ORD: "Chicago", CMH: "Columbus",
  DFW: "Dallas", DEN: "Denver", DTW: "Detroit", HNL: "Honolulu", IAH: "Houston", IND: "Indianapolis",
  MCI: "Kansas City", LAS: "Las Vegas", LAX: "Los Angeles", MEM: "Memphis", MIA: "Miami",
  MSP: "Minneapolis", BNA: "Nashville", EWR: "Newark", JFK: "New York", LGA: "New York",
  OMA: "Omaha", ORF: "Norfolk", PHL: "Philadelphia", PHX: "Phoenix", PIT: "Pittsburgh",
  PDX: "Portland", RIC: "Richmond", SMF: "Sacramento", SLC: "Salt Lake City", SAN: "San Diego",
  SJC: "San Jose", SFO: "San Francisco", SEA: "Seattle", STL: "St. Louis", TPA: "Tampa",
  IAD: "Ashburn", MCO: "Orlando", JAX: "Jacksonville", ANC: "Anchorage", ABQ: "Albuquerque",
  AUS: "Austin", SAT: "San Antonio", RDU: "Raleigh", BGR: "Bangor", YYZ: "Toronto", YUL: "Montreal",
  YVR: "Vancouver", YYC: "Calgary", YEG: "Edmonton", YWG: "Winnipeg", YOW: "Ottawa", YXE: "Saskatoon",
  YHZ: "Halifax", MEX: "Mexico City", GDL: "Guadalajara", QRO: "Querétaro", MTY: "Monterrey",
  // Central and South America, Caribbean
  GRU: "São Paulo", GIG: "Rio de Janeiro", BSB: "Brasília", POA: "Porto Alegre", CWB: "Curitiba",
  FOR: "Fortaleza", REC: "Recife", SSA: "Salvador", BEL: "Belém", MAO: "Manaus", CNF: "Belo Horizonte",
  FLN: "Florianópolis", VCP: "Campinas", EZE: "Buenos Aires", COR: "Córdoba", SCL: "Santiago",
  LIM: "Lima", BOG: "Bogotá", MDE: "Medellín", UIO: "Quito", GYE: "Guayaquil", CCS: "Caracas",
  ASU: "Asunción", MVD: "Montevideo", LPB: "La Paz", PTY: "Panama City", SJO: "San José",
  GUA: "Guatemala City", SAL: "San Salvador", TGU: "Tegucigalpa", SDQ: "Santo Domingo",
  SJU: "San Juan", KIN: "Kingston", POS: "Port of Spain", CUR: "Willemstad",
});

/** "MAA, Chennai", or the code alone when its city is not known. */
export function coloName(colo) {
  if (!colo) return null;
  const city = COLO_CITIES[colo];
  return city ? `${colo}, ${city}` : colo;
}

/** The data center code in Cloudflare's /cdn-cgi/trace text (its `colo=` line). */
export function parseTrace(text) {
  const line = String(text ?? "").split("\n").find((l) => l.startsWith("colo="));
  const colo = line?.slice(5).trim().toUpperCase();
  return colo && /^[A-Z]{3}$/.test(colo) ? colo : null;
}

/** The data center code at the end of a Cloudflare `cf-ray` header, like 8f1c2d3e4f5a6b7c-MAA. */
export function coloFromRay(ray) {
  const m = /-([A-Za-z]{3})$/.exec(String(ray ?? "").trim());
  return m ? m[1].toUpperCase() : null;
}

/**
 * Finds the Cloudflare data center a browser reaches the relay through, by
 * asking the relay's host for /cdn-cgi/trace. That is a separate request
 * from the call's own connection: it nearly always lands at the same data
 * center, but nothing guarantees it. If the relay's host does not let this
 * page read its answer, asks the page's own host instead (`source: "page"`),
 * which is where this browser meets Cloudflare and is only a likely match
 * for the relay. Resolves with { colo, city, name, source } or null.
 *
 * @param {string} relayUrl
 * @param {object} [options]
 * @param {typeof fetch} [options.fetch]
 * @param {string|null} [options.pageOrigin]  default: the page's origin
 * @param {number} [options.timeoutMs]  for each request, default 5000
 */
export async function findRelayLocation(relayUrl, { fetch = globalThis.fetch, pageOrigin = globalThis.location?.origin ?? null, timeoutMs = 5000 } = {}) {
  if (typeof fetch !== "function") return null;
  let relayOrigin;
  try {
    relayOrigin = new URL(relayUrl).origin;
  } catch {
    return null;
  }
  const ask = async (origin) => {
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    const timer = setTimeout(() => controller?.abort(), timeoutMs);
    try {
      const r = await fetch(`${origin}/cdn-cgi/trace`, { signal: controller?.signal, cache: "no-store", credentials: "omit" });
      if (!r.ok) return null;
      return parseTrace(await r.text());
    } catch {
      return null;
    } finally {
      clearTimeout(timer);
    }
  };
  const tries = [[relayOrigin, "relay"]];
  if (pageOrigin && pageOrigin !== "null" && pageOrigin !== relayOrigin) tries.push([pageOrigin, "page"]);
  for (const [origin, source] of tries) {
    const colo = await ask(origin);
    if (colo) return { colo, city: COLO_CITIES[colo] ?? null, name: coloName(colo), source };
  }
  return null;
}

/**
 * Times a round trip to the relay's host where the browser reports none
 * for the call (Chrome's WebTransport has no getStats()): two requests for
 * /cdn-cgi/trace, timing the second, which reuses the first's connection.
 * It is HTTP to the same host, on a connection of its own, so it is close
 * to the call's round trip but not the same. Resolves with ms, or null.
 *
 * @param {string} relayUrl
 * @param {object} [options]
 * @param {typeof fetch} [options.fetch]
 * @param {() => number} [options.now]  a clock in ms
 * @param {number} [options.timeoutMs]
 */
export async function timeRelay(relayUrl, { fetch = globalThis.fetch, now = () => globalThis.performance?.now?.() ?? Date.now(), timeoutMs = 5000 } = {}) {
  if (typeof fetch !== "function") return null;
  let url;
  try {
    url = `${new URL(relayUrl).origin}/cdn-cgi/trace`;
  } catch {
    return null;
  }
  const once = async () => {
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    const timer = setTimeout(() => controller?.abort(), timeoutMs);
    try {
      const r = await fetch(url, { signal: controller?.signal, cache: "no-store", credentials: "omit" });
      await r.text();
      return r.ok;
    } catch {
      return false;
    } finally {
      clearTimeout(timer);
    }
  };
  if (!(await once())) return null;
  const start = now();
  if (!(await once())) return null;
  return Math.max(0, now() - start);
}

/**
 * Turns running counters into rates between two looks. Keep one per stats
 * view and pass each counter set with the object it belongs to: a new
 * object (a new publisher after a reconnect, say) starts afresh. Looks
 * closer together than `minIntervalMs` get the rates of the last full
 * interval, so a second reader (a test, a second view) does not skew them.
 */
export class RateMeter {
  #last = new WeakMap();

  constructor({ minIntervalMs = 500 } = {}) {
    this.minIntervalMs = minIntervalMs;
  }

  /**
   * Per-second rates of each field of `counters` since the last look for
   * `key`, or nulls on the first look. `now` is in ms.
   */
  rates(key, counters, now = globalThis.performance?.now?.() ?? Date.now()) {
    const keyed = key && typeof key === "object";
    const prev = keyed ? this.#last.get(key) : null;
    if (prev && now - prev.at < this.minIntervalMs) return { ...prev.rates };
    const out = {};
    for (const [name, value] of Object.entries(counters)) {
      const before = prev?.counters[name];
      const seconds = prev ? (now - prev.at) / 1000 : 0;
      out[name] = prev && seconds > 0 && Number.isFinite(value) && Number.isFinite(before) && value >= before ? (value - before) / seconds : null;
    }
    if (keyed) this.#last.set(key, { at: now, counters: { ...counters }, rates: out });
    return out;
  }
}
