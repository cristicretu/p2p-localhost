/**
 * The cookies of one guest.
 *
 * A Service Worker can neither read a request's Cookie header nor set one from its answer, so the host does what the
 * browser would: it keeps what the dev server sets and sends it back with the guest's next requests. Cookies the page's
 * own scripts may see also live in the guest's browser, which has the last word on those.
 */

/** Where a cookie applies when its Path is missing: the folder of the page that set it. */
function folderOf(path) {
  const clean = path.split(/[?#]/, 1)[0];
  const end = clean.lastIndexOf('/');
  return clean.startsWith('/') && end > 0 ? clean.slice(0, end) : '/';
}

function applies(cookiePath, path) {
  const clean = path.split(/[?#]/, 1)[0];
  return clean === cookiePath || clean.startsWith(cookiePath.endsWith('/') ? cookiePath : `${cookiePath}/`);
}

export class CookieJar {
  constructor() {
    this.cookies = new Map(); // name and path -> { name, value, path, expires, httpOnly }
  }

  /**
   * Keeps one Set-Cookie line. Returns what the guest's browser should do with it, as a string for `document.cookie`,
   * or null when the page isn't meant to know.
   */
  store(line, requestPath, now = Date.now()) {
    const [pair, ...attributes] = line.split(';');
    const eq = pair.indexOf('=');
    const name = pair.slice(0, eq).trim();
    if (eq < 1 || !name) return null;
    const cookie = { name, value: pair.slice(eq + 1).trim(), path: folderOf(requestPath), expires: Infinity, httpOnly: false };
    let secure = false;
    let maxAge = null;
    for (const attribute of attributes) {
      const [key, ...rest] = attribute.split('=');
      const value = rest.join('=').trim();
      switch (key.trim().toLowerCase()) {
        case 'path': if (value.startsWith('/')) cookie.path = value; break;
        case 'max-age': if (/^-?\d+$/.test(value)) maxAge = Number(value); break;
        case 'expires': { const at = Date.parse(value); if (!Number.isNaN(at)) cookie.expires = at; break; }
        case 'httponly': cookie.httpOnly = true; break;
        case 'secure': secure = true; break;
        // The guest sees the server as localhost, and a browser refuses cookies for somebody else's domain
        case 'domain': if (value && value.replace(/^\./, '').toLowerCase() !== 'localhost') return null; break;
      }
    }
    if (maxAge !== null) cookie.expires = now + maxAge * 1000;

    const key = `${name};${cookie.path}`;
    const before = this.cookies.get(key);
    const gone = cookie.expires <= now;
    if (gone) this.cookies.delete(key);
    else this.cookies.set(key, cookie); // Setting it again keeps its place in the order, as in a browser

    // A cookie that turns HttpOnly must stop being readable in the browser
    const hide = cookie.httpOnly && before && !before.httpOnly;
    if (cookie.httpOnly && !gone && !hide) return null;
    const expires = gone || hide ? 0 : cookie.expires;
    return [
      `${name}=${gone || hide ? '' : cookie.value}`,
      `path=${cookie.path}`,
      expires !== Infinity && `expires=${new Date(Math.min(expires, 8.64e15)).toUTCString()}`,
      secure && 'secure',
    ].filter(Boolean).join('; ');
  }

  /**
   * The Cookie header for a request. `visible` is what the guest's browser has at "/" (`document.cookie`). Without it,
   * as with a viewer from before 0.1.2, everything comes from here. With null nothing is sent.
   */
  header(path, visible, now = Date.now()) {
    if (visible === null) return '';
    const own = [];
    for (const [key, cookie] of this.cookies) {
      if (cookie.expires <= now) this.cookies.delete(key);
      else if (applies(cookie.path, path)) own.push(cookie);
    }
    own.sort((a, b) => b.path.length - a.path.length);
    if (visible === undefined) return own.map((c) => `${c.name}=${c.value}`).join('; ');

    const seen = visible ? visible.split('; ') : [];
    const nameOf = (pair) => pair.split('=', 1)[0];
    const hidden = new Set(own.filter((c) => c.httpOnly).map((c) => c.name));
    const names = new Set(seen.map(nameOf));
    // The browser didn't list the ones that only apply to a folder, so those come from here as well
    const mine = own.filter((c) => c.httpOnly || (c.path !== '/' && !names.has(c.name)));
    return [...mine.map((c) => `${c.name}=${c.value}`), ...seen.filter((pair) => !hidden.has(nameOf(pair)))].join('; ');
  }
}

/** The jars of everyone who opened a link, so a guest who reloads is still signed in. */
export class CookieJars {
  constructor(limit = 1000) {
    this.limit = limit;
    this.jars = new Map(); // guest id -> CookieJar, the most recent last
  }

  of(guest) {
    const jar = this.jars.get(guest) || new CookieJar();
    this.jars.delete(guest);
    this.jars.set(guest, jar);
    if (this.jars.size > this.limit) this.jars.delete(this.jars.keys().next().value);
    return jar;
  }
}
