import ast
import builtins
import json
import os
import sys

ALLOWED_MODULES = frozenset(
    "math json re datetime statistics collections itertools functools decimal fractions string operator".split()
)
BANNED_NAMES = frozenset(
    "eval exec compile open __import__ breakpoint input globals locals vars help exit quit "
    "memoryview copyright credits license".split()
)
BANNED_ATTRS = frozenset(
    "__class__ __bases__ __base__ __subclasses__ __mro__ __globals__ __builtins__ __code__ "
    "__closure__ __dict__ __loader__ __spec__ __getattribute__ __reduce__ __reduce_ex__ "
    "__self__ __func__ __module__ __import__ gi_frame gi_code cr_frame cr_code f_globals "
    "f_locals f_builtins tb_frame".split()
)


class Fail(Exception):
    def __init__(self, kind, message, **extra):
        super().__init__(message)
        self.info = dict(extra, kind=kind, message=message)


def error_text(info):
    return "E" + json.dumps(info, ensure_ascii=True)


def locate(exc):
    tb = exc.__traceback__
    last = None
    while tb is not None:
        if tb.tb_frame.f_code.co_filename == "user.py":
            last = tb
        tb = tb.tb_next
    if last is None:
        return {}
    where = {"line": last.tb_lineno}
    try:
        index = last.tb_lasti // 2
        for i, pos in enumerate(last.tb_frame.f_code.co_positions()):
            if i == index:
                if pos[2] is not None:
                    where["column"] = pos[2] + 1
                break
    except Exception:
        pass
    return where


def describe_exception(exc):
    name = type(exc).__name__
    text = str(exc)
    if len(text) > 2000:
        text = text[:2000] + "..."
    return name + ": " + text if text else name


def runtime_failure(exc, index=None):
    if isinstance(exc, MemoryError):
        return Fail("memory", "MemoryError")
    extra = locate(exc)
    if index is not None:
        extra["row_index"] = index
    return Fail("runtime", describe_exception(exc), **extra)


def validate_tree(tree):
    for node in ast.walk(tree):
        line = getattr(node, "lineno", None)
        col = getattr(node, "col_offset", None)
        where = {"line": line, "column": None if col is None else col + 1}
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root not in ALLOWED_MODULES:
                    raise Fail("rejected", "import of '%s' is not allowed; allowed modules: %s" % (alias.name, ", ".join(sorted(ALLOWED_MODULES))), **where)
        elif isinstance(node, ast.ImportFrom):
            root = (node.module or "").split(".")[0]
            if node.level != 0 or root not in ALLOWED_MODULES:
                raise Fail("rejected", "import from '%s' is not allowed; allowed modules: %s" % (node.module, ", ".join(sorted(ALLOWED_MODULES))), **where)
        elif isinstance(node, ast.Name) and node.id in BANNED_NAMES:
            raise Fail("rejected", "use of '%s' is not allowed" % node.id, **where)
        elif isinstance(node, ast.Attribute) and node.attr in BANNED_ATTRS:
            raise Fail("rejected", "access to attribute '%s' is not allowed" % node.attr, **where)


def restricted_builtins():
    table = {k: v for k, v in vars(builtins).items() if k not in BANNED_NAMES}
    real_import = builtins.__import__

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        if level != 0 or name.split(".")[0] not in ALLOWED_MODULES:
            raise ImportError("import of '%s' is not allowed" % name)
        return real_import(name, globals, locals, fromlist, level)

    table["__import__"] = guarded_import
    return table


def compile_source(source):
    try:
        tree = ast.parse(source, filename="user.py")
    except SyntaxError as e:
        raise Fail("syntax", e.msg or "invalid syntax", line=e.lineno, column=e.offset)
    except (ValueError, RecursionError, MemoryError) as e:
        raise Fail("syntax", "source cannot be parsed: " + describe_exception(e))
    validate_tree(tree)
    namespace = {"__builtins__": restricted_builtins(), "__name__": "user"}
    try:
        body = tree.body
        if len(body) == 1 and isinstance(body[0], ast.Expr):
            code = compile(ast.Expression(body[0].value), "user.py", "eval")
            fn = eval(code, namespace)
        else:
            exec(compile(tree, "user.py", "exec"), namespace)
            fn = namespace.get("fn")
            if fn is None:
                names = [n.name for n in body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
                fn = namespace.get(names[-1]) if names else None
    except Fail:
        raise
    except BaseException as e:
        raise runtime_failure(e)
    if not callable(fn):
        raise Fail("runtime", "source must be a lambda or define a function (named `fn`, or the last `def`)")
    return fn


def check_json(value, depth=0):
    if value is None or isinstance(value, (bool, str)):
        return
    if isinstance(value, int):
        return
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise Fail("not_serializable", "non-finite float (%r)" % value)
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            check_json(item, depth + 1)
        return
    if isinstance(value, dict):
        for k, item in value.items():
            if not isinstance(k, str):
                raise Fail("not_serializable", "dict key %r is a %s; keys must be str" % (k, type(k).__name__))
            check_json(item, depth + 1)
        return
    raise Fail("not_serializable", "%s is not JSON-serializable (convert to str, number, list or dict)" % type(value).__name__)


def dumps(value, index):
    try:
        check_json(value)
        return json.dumps(value, separators=(",", ":"), allow_nan=False, ensure_ascii=True)
    except Fail as f:
        f.info["row_index"] = index
        raise
    except (TypeError, ValueError, RecursionError, OverflowError) as e:
        raise Fail("not_serializable", describe_exception(e), row_index=index)


def is_awaitable(v):
    return hasattr(v, "__await__") or hasattr(v, "__anext__")


def wrong(op, expected, value, index):
    return Fail("wrong_return_type", "", op=op, expected=expected, got=type(value).__name__, row_index=index)


def run_op(fn, op, rows):
    if not isinstance(rows, list):
        raise Fail("invalid_input", "rows must be a JSON array")
    parts = []
    i = -1
    try:
        if op == "map":
            for i, row in enumerate(rows):
                v = fn(row)
                if is_awaitable(v):
                    raise wrong(op, "a plain value (async functions are not supported)", v, i)
                parts.append(dumps(v, i))
        elif op == "apply":
            for i, row in enumerate(rows):
                if not isinstance(row, list):
                    raise Fail("invalid_input", "apply rows must be arrays of arguments", row_index=i)
                v = fn(*row)
                if is_awaitable(v):
                    raise wrong(op, "a plain value (async functions are not supported)", v, i)
                parts.append(dumps(v, i))
        elif op == "filter":
            for i, row in enumerate(rows):
                keep = fn(row)
                if not isinstance(keep, bool):
                    raise wrong(op, "bool", keep, i)
                if keep:
                    parts.append(dumps(row, i))
        elif op == "flat_map":
            for i, row in enumerate(rows):
                v = fn(row)
                if not isinstance(v, (list, tuple)):
                    raise wrong(op, "list", v, i)
                for item in v:
                    parts.append(dumps(item, i))
        elif op == "key_by":
            for i, row in enumerate(rows):
                k = fn(row)
                ok = k is None or isinstance(k, (bool, str, int)) or (isinstance(k, float) and k == k and k not in (float("inf"), float("-inf")))
                if not ok:
                    raise Fail(
                        "unsupported_key",
                        "key_by returned %s; keys must be a string, finite number, boolean or None" % type(k).__name__,
                        row_index=i,
                    )
                parts.append("[" + dumps(k, i) + "," + dumps(row, i) + "]")
        elif op == "reduce":
            if rows:
                acc = rows[0]
                for i in range(1, len(rows)):
                    acc = fn(acc, rows[i])
                    if is_awaitable(acc):
                        raise wrong(op, "a plain value (async functions are not supported)", acc, i)
                parts.append(dumps(acc, len(rows) - 1))
        else:
            raise Fail("invalid_input", "unknown op " + str(op))
    except Fail:
        raise
    except BaseException as e:
        raise runtime_failure(e, i if i >= 0 else None)
    return "K%d,%d\n[%s]" % (len(rows), len(parts), ",".join(parts))


def run_pickled(req):
    try:
        import base64
        import cloudpickle
    except ImportError as e:
        raise Fail("unavailable", "cloudpickle is required to run Python tasks (pip install cloudpickle): " + str(e))
    install_seccomp(req)
    try:
        fn = cloudpickle.loads(base64.b64decode(req["fn_b64"]))
    except BaseException as e:
        raise Fail("runtime", "task function failed to unpickle: " + describe_exception(e))
    try:
        result = fn(req["data"])
    except BaseException as e:
        raise runtime_failure(e)
    try:
        text = json.dumps(result, separators=(",", ":"), ensure_ascii=True)
    except (TypeError, ValueError, RecursionError, OverflowError) as e:
        raise Fail("not_serializable", describe_exception(e))
    return "K0,0\n" + text


def install_seccomp(req):
    program = req.get("seccomp")
    if not program:
        return
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(38, 1, 0, 0, 0) != 0:  # PR_SET_NO_NEW_PRIVS
            raise OSError(ctypes.get_errno(), "PR_SET_NO_NEW_PRIVS failed")
        raw = bytes.fromhex(program)
        buf = ctypes.create_string_buffer(raw, len(raw))

        class SockFprog(ctypes.Structure):
            _fields_ = [("len", ctypes.c_ushort), ("filter", ctypes.c_void_p)]

        fprog = SockFprog(len(raw) // 8, ctypes.addressof(buf))
        if libc.prctl(22, 2, ctypes.byref(fprog), 0, 0) != 0:  # PR_SET_SECCOMP, FILTER
            raise OSError(ctypes.get_errno(), "PR_SET_SECCOMP failed")
    except Exception as e:
        if req.get("seccomp_required"):
            raise Fail("unavailable", "seccomp filter could not be installed: " + describe_exception(e))
        sys.stderr.write("atomic-sandbox: seccomp not installed: %s\n" % describe_exception(e))


def handle(req):
    mode = req.get("mode")
    if mode == "pickle":
        return run_pickled(req)
    install_seccomp(req)
    fn = compile_source(req["source"])
    if mode == "validate":
        return "K0,0\n[]"
    return run_op(fn, req["op"], req["rows"])


def main():
    proto = os.fdopen(os.dup(1), "wb")
    raw = sys.stdin.buffer.read()
    null = os.open(os.devnull, os.O_RDWR)
    os.dup2(null, 0)
    os.dup2(null, 1)
    os.close(null)
    try:
        req = json.loads(raw)
        del raw
        reply = handle(req)
    except Fail as f:
        reply = error_text(f.info)
    except MemoryError:
        reply = error_text({"kind": "memory", "message": "MemoryError"})
    except BaseException as e:
        reply = error_text({"kind": "internal", "message": describe_exception(e)})
    proto.write(reply.encode("utf-8", "replace"))
    proto.flush()
    os._exit(0)


main()
