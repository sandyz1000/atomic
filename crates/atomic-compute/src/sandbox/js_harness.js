(function () {
  'use strict';

  // Everything the harness uses is captured here, before user code can patch a prototype.
  const call = Function.prototype.call;
  const arrayPush = call.bind(Array.prototype.push);
  const arrayJoin = call.bind(Array.prototype.join);
  const strSlice = call.bind(String.prototype.slice);
  const regexExec = call.bind(RegExp.prototype.exec);
  const toText = String;
  const TypeError_ = TypeError;
  const stringify = JSON.stringify;
  const parse = JSON.parse;
  const isArray = Array.isArray;
  const isFinite_ = Number.isFinite;
  const toTag = Object.prototype.toString;
  const LOC = /user\.js:(\d+):(\d+)/;

  let userFn = null;

  class Typed {
    constructor(info) {
      this.info = info;
    }
  }

  function describe(v) {
    if (v === null) return 'null';
    if (isArray(v)) return 'array';
    return typeof v;
  }

  function messageOf(e) {
    try {
      let text;
      if (e !== null && typeof e === 'object' && typeof e.message === 'string') {
        text = (typeof e.name === 'string' ? e.name : 'Error') + ': ' + e.message;
      } else {
        text = toText(e);
      }
      return text.length > 2000 ? strSlice(text, 0, 2000) + '...' : text;
    } catch (_) {
      return 'unprintable exception';
    }
  }

  function failure(e, index) {
    const info = { kind: 'runtime', message: messageOf(e) };
    if (index !== undefined && index >= 0) info.row_index = index;
    try {
      const stack = e !== null && typeof e === 'object' ? e.stack : '';
      const m = typeof stack === 'string' ? regexExec(LOC, stack) : null;
      if (m) {
        info.line = +m[1];
        info.column = +m[2];
      }
    } catch (_) {}
    return 'E' + stringify(info);
  }

  function wrongType(op, expected, got, index) {
    return new Typed({ kind: 'wrong_return_type', op: op, expected: expected, got: got, row_index: index });
  }

  function replacer(key, v) {
    switch (typeof v) {
      case 'number':
        if (!isFinite_(v)) {
          throw new Typed({ kind: 'not_serializable', message: 'non-finite number (' + v + ')' + (key ? ' at "' + key + '"' : '') });
        }
        return v;
      case 'undefined':
        throw new Typed({ kind: 'not_serializable', message: 'undefined' + (key ? ' at "' + key + '"' : '') + '; use null' });
      case 'function':
      case 'symbol':
      case 'bigint':
        throw new Typed({ kind: 'not_serializable', message: typeof v + (key ? ' at "' + key + '"' : '') });
      case 'object':
        if (v !== null) {
          const tag = toTag.call(v);
          if (tag === '[object Map]' || tag === '[object Set]' || tag === '[object Promise]') {
            throw new Typed({ kind: 'not_serializable', message: strSlice(tag, 8, -1) + (key ? ' at "' + key + '"' : '') });
          }
        }
        return v;
      default:
        return v;
    }
  }

  function ser(v, index) {
    try {
      const s = stringify(v, replacer);
      if (s === undefined) throw new Typed({ kind: 'not_serializable', message: 'undefined; use null' });
      return s;
    } catch (e) {
      if (e instanceof Typed) {
        e.info.row_index = index;
        throw e;
      }
      throw new Typed({ kind: 'not_serializable', message: messageOf(e), row_index: index });
    }
  }

  function notPromise(op, v, index) {
    if (v !== null && (typeof v === 'object' || typeof v === 'function') && typeof v.then === 'function') {
      throw wrongType(op, 'a plain value (async functions and promises are not supported)', 'Promise', index);
    }
  }

  globalThis.__set_fn = function (f) {
    if (typeof f !== 'function') {
      throw new TypeError_('source must evaluate to a function, got ' + describe(f));
    }
    userFn = f;
    delete globalThis.__set_fn;
  };

  globalThis.__run_op = function (op, text) {
    let rows;
    try {
      rows = parse(text);
    } catch (e) {
      return 'E' + stringify({ kind: 'invalid_input', message: 'rows are not valid JSON: ' + messageOf(e) });
    }
    if (!isArray(rows)) return 'E' + stringify({ kind: 'invalid_input', message: 'rows must be a JSON array' });

    const n = rows.length;
    const fn = userFn;
    const parts = [];
    let i = -1;
    try {
      switch (op) {
        case 'map':
          for (i = 0; i < n; i++) {
            const v = fn(rows[i]);
            notPromise(op, v, i);
            arrayPush(parts, ser(v, i));
          }
          break;
        case 'apply':
          for (i = 0; i < n; i++) {
            const args = rows[i];
            if (!isArray(args)) throw new Typed({ kind: 'invalid_input', message: 'apply rows must be arrays of arguments', row_index: i });
            const v = fn(...args);
            notPromise(op, v, i);
            arrayPush(parts, ser(v, i));
          }
          break;
        case 'filter':
          for (i = 0; i < n; i++) {
            const keep = fn(rows[i]);
            if (typeof keep !== 'boolean') throw wrongType(op, 'boolean', describe(keep), i);
            if (keep) arrayPush(parts, ser(rows[i], i));
          }
          break;
        case 'flat_map':
          for (i = 0; i < n; i++) {
            const v = fn(rows[i]);
            if (!isArray(v)) throw wrongType(op, 'array', describe(v), i);
            for (let j = 0; j < v.length; j++) arrayPush(parts, ser(v[j], i));
          }
          break;
        case 'key_by':
          for (i = 0; i < n; i++) {
            const k = fn(rows[i]);
            const t = typeof k;
            if (!(k === null || t === 'string' || t === 'boolean' || (t === 'number' && isFinite_(k)))) {
              throw new Typed({
                kind: 'unsupported_key',
                message: 'key_by returned ' + describe(k) + '; keys must be a string, finite number, boolean or null',
                row_index: i,
              });
            }
            arrayPush(parts, '[' + stringify(k) + ',' + ser(rows[i], i) + ']');
          }
          break;
        case 'reduce':
          if (n > 0) {
            let acc = rows[0];
            for (i = 1; i < n; i++) {
              acc = fn(acc, rows[i]);
              notPromise(op, acc, i);
            }
            arrayPush(parts, ser(acc, n - 1));
          }
          break;
        default:
          return 'E' + stringify({ kind: 'invalid_input', message: 'unknown op ' + op });
      }
      return 'K' + n + ',' + parts.length + '\n[' + arrayJoin(parts, ',') + ']';
    } catch (e) {
      if (e instanceof Typed) return 'E' + stringify(e.info);
      return failure(e, i);
    }
  };

  globalThis.__run_partition = function (ctxText, dataText) {
    try {
      globalThis.__ctx = ctxText === '' ? undefined : parse(ctxText);
      const data = parse(dataText);
      const v = userFn(data);
      notPromise('partition', v, undefined);
      const s = stringify(v);
      if (s === undefined) {
        return 'E' + stringify({ kind: 'not_serializable', message: 'function returned ' + describe(v) });
      }
      return 'K0,0\n' + s;
    } catch (e) {
      if (e instanceof Typed) return 'E' + stringify(e.info);
      return failure(e, undefined);
    }
  };

  delete globalThis.Deno;
})();
