"""``flowfile run ui`` serves where ``--host`` and ``--port`` say, takes its server extension's flags, and serves only
the editor.

A host other machines reach is served only in a server mode, where everyone signs in; in the default mode it is
refused before anything is served. A server extension that binds the socket first has it handed to the server.

The command is parsed with ``start_server`` stubbed, and ``start_server`` runs with ``flowfile_core.main.run``
stubbed and a bare app in place of core's, so no port is bound and no browser opens; every setting it changes is
restored after the test.
"""

import json
import os
import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import flowfile.web as web
import flowfile_core.main as core_main
from flowfile.__main__ import main
from flowfile_core.configs import settings
from flowfile_core.routes.catalog import router as catalog_router
from shared.tests import toy_server_extension as toy

HOME = re.compile(r"\./|(\.\./)+")


def test_run_ui_lists_its_server_extension_s_flags_in_its_help(monkeypatch, capsys):
    toy.use(monkeypatch, toy)
    monkeypatch.setattr(sys, "argv", ["flowfile", "run", "ui", "--help"])

    with pytest.raises(SystemExit) as exited:
        main()

    assert exited.value.code == 0
    out = capsys.readouterr().out
    for flag in ("--toy", "--host", "--port"):
        assert flag in out


def test_run_ui_without_an_extension_refuses_a_flag_it_does_not_know(monkeypatch, capsys):
    toy.use(monkeypatch, None)
    monkeypatch.setattr(sys, "argv", ["flowfile", "run", "ui", "--toy", "t"])

    with pytest.raises(SystemExit) as exited:
        main()

    assert exited.value.code == 2
    assert "unrecognized arguments: --toy" in capsys.readouterr().err


def test_run_ui_hands_host_and_port_to_the_server_and_takes_its_extension_s_flags(monkeypatch):
    toy.use(monkeypatch, toy)
    started = []
    monkeypatch.setattr(web, "start_server", lambda **kwargs: started.append(kwargs))
    argv = ["flowfile", "run", "ui", "--host", "0.0.0.0", "--port", "8080", "--no-browser", "--toy", "t"]
    monkeypatch.setattr(sys, "argv", argv)

    main()

    assert started == [{"host": "0.0.0.0", "port": 8080, "open_browser": False}]
    assert settings.parse_args().host == "0.0.0.0"


def test_run_ui_without_flags_serves_this_machine_only(monkeypatch):
    started = []
    monkeypatch.setattr(web, "start_server", lambda **kwargs: started.append(kwargs))
    monkeypatch.setattr(sys, "argv", ["flowfile", "run", "ui", "--no-browser"])

    main()

    assert started == [{"host": "127.0.0.1", "port": 63578, "open_browser": False}]


@pytest.mark.parametrize(
    "flags,port", [([], 63578), (["--port", "8080"], 8080)], ids=["no port", "a port given"]
)
def test_run_core_serves_63578_unless_given_a_port(monkeypatch, flags, port):
    started = []
    monkeypatch.setattr(core_main, "run", lambda host, port: started.append((host, port)))
    monkeypatch.setattr(sys, "argv", ["flowfile", "run", "core", "--host", "127.0.0.1", *flags])

    main()

    assert started == [("127.0.0.1", port)]


@pytest.fixture
def editor_files(tmp_path, monkeypatch):
    """A built editor of two files, and a file beside its folder that it must never serve."""
    static = tmp_path / "static"
    (static / "assets").mkdir(parents=True)
    (static / "index.html").write_text("<html>editor</html>", encoding="utf-8")
    (static / "assets" / "app.js").write_text("console.log('editor')", encoding="utf-8")
    (tmp_path / "secret.txt").write_text("not the editor's", encoding="utf-8")
    monkeypatch.setattr(web, "static_dir", static)
    return tmp_path


@pytest.fixture
def served(monkeypatch) -> dict:
    """Runs ``start_server`` up to uvicorn: the app it extends and the host and port it hands core's ``run``."""
    seen: dict = {"app": FastAPI()}
    monkeypatch.setattr(core_main, "app", seen["app"])
    monkeypatch.setattr(core_main, "run", lambda host, port: seen.update(host=host, port=port))
    monkeypatch.setattr(settings.OFFLOAD_TO_WORKER, "value", settings.OFFLOAD_TO_WORKER.value)
    monkeypatch.setattr(settings.SINGLE_FILE_MODE, "value", settings.SINGLE_FILE_MODE.value)
    monkeypatch.setattr(settings, "WORKER_URL", settings.WORKER_URL)
    monkeypatch.setenv("FLOWFILE_MODE", os.environ.get("FLOWFILE_MODE", "electron"))
    monkeypatch.setenv("FLOWFILE_WORKER_LOCAL_FILES", "0")
    for name in ("CORE_HOST", "CORE_PORT"):
        monkeypatch.setenv(name, os.environ.get(name, ""))
    return seen


@pytest.mark.parametrize("mode", ["server", "docker"])
def test_a_server_mode_serves_on_any_host_and_port_and_marks_the_editor_and_worker_it_mounts(
    mode, served, editor_files, monkeypatch
):
    monkeypatch.setenv("FLOWFILE_MODE", mode)

    web.start_server(host="0.0.0.0", port=8080, open_browser=False)

    assert (served["host"], served["port"]) == ("0.0.0.0", 8080)
    assert settings.WORKER_URL == "http://127.0.0.1:8080/worker"
    assert (served["app"].state.editor_path, served["app"].state.worker_path) == ("/ui", "/worker")


def test_run_ui_on_a_host_other_machines_reach_is_refused_in_the_default_mode(served, monkeypatch, capsys):
    monkeypatch.delenv("FLOWFILE_MODE", raising=False)
    argv = ["flowfile", "run", "ui", "--host", "0.0.0.0", "--no-browser"]
    monkeypatch.setattr(sys, "argv", argv)

    with pytest.raises(SystemExit) as exited:
        main()

    assert exited.value.code == 2
    assert "host" not in served
    assert not hasattr(served["app"].state, "worker_path")
    err = capsys.readouterr().err
    assert "Not serving on 0.0.0.0" in err
    assert "FLOWFILE_MODE=docker" in err


@pytest.mark.parametrize("mode", ["electron", "package"])
@pytest.mark.parametrize("host", ["0.0.0.0", "::", "192.168.1.10"])
def test_outside_a_server_mode_no_host_but_a_loopback_one_is_served(mode, host, served, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    worker_url = settings.WORKER_URL

    with pytest.raises(SystemExit) as exited:
        web.start_server(host=host, port=8080, open_browser=False)

    assert exited.value.code == 2
    assert "host" not in served
    assert settings.WORKER_URL == worker_url
    assert not hasattr(served["app"].state, "worker_path")


@pytest.mark.parametrize("host", ["localhost", "127.0.0.2", "::1"])
def test_the_default_mode_serves_a_loopback_host(host, served, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "electron")

    web.start_server(host=host, port=8080, open_browser=False)

    assert (served["host"], served["port"]) == (host, 8080)
    assert urlsplit(settings.WORKER_URL).port == 8080


def test_a_server_without_the_editor_s_files_marks_no_editor(served, tmp_path, monkeypatch):
    monkeypatch.setattr(web, "static_dir", tmp_path / "missing")

    web.start_server(open_browser=False)

    assert (served["host"], served["port"]) == ("127.0.0.1", 63578)
    assert not hasattr(served["app"].state, "editor_path")
    assert served["app"].state.worker_path == "/worker"


def test_the_editor_is_served_at_ui_slash_and_never_a_file_outside_its_folder(served, editor_files):
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/ui", "/ui/", "/ui/#token=t", "/ui/index.html"):
        response = client.get(path, follow_redirects=False)
        assert (response.status_code, response.text) == (200, "<html>editor</html>"), path
    assert client.get("/ui/assets/app.js").text == "console.log('editor')"
    for path in (f"/ui/{editor_files / 'secret.txt'}", "/ui/..%2Fsecret.txt", "/ui/%2Fetc%2Fhosts", "/ui/flows/1"):
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 307, path
        assert HOME.fullmatch(response.headers["location"]), path
        assert "not the editor's" not in response.text, path


def test_the_worker_s_children_send_their_logs_to_the_port_it_serves_on(served, editor_files, monkeypatch):
    import subprocess

    monkeypatch.setenv("FLOWFILE_MODE", "server")

    web.start_server(host="0.0.0.0", port=8123, open_browser=False)

    assert (os.environ["CORE_HOST"], os.environ["CORE_PORT"]) == ("127.0.0.1", "8123")
    child = subprocess.run(
        [sys.executable, "-c", "from flowfile_worker import configs; print(configs.FLOWFILE_CORE_URI)"],
        capture_output=True, text=True, env=os.environ, check=True,
    )
    assert child.stdout.strip().splitlines()[-1] == "http://127.0.0.1:8123"


INDEX = '<!doctype html>\n<html lang="en">\n<head>\n<title>Flowfile</title>\n</head>\n<body></body>\n</html>\n'
META = '<meta name="flowfile-base-path" content="/x/y">'


@pytest.fixture
def editor_page(editor_files):
    """The built editor with an ``index.html`` that has a ``<head>``, as a real build has."""
    (web.static_dir / "index.html").write_bytes(INDEX.encode())
    return editor_files


def test_without_a_base_path_the_editor_s_page_is_served_as_its_own_bytes(served, editor_page, monkeypatch):
    monkeypatch.delenv(web.BASE_PATH_VARIABLE, raising=False)
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/ui", "/ui/", "/ui/index.html"):
        assert client.get(path, follow_redirects=False).content == INDEX.encode(), path


def test_with_a_base_path_the_editor_s_page_names_it_with_or_without_the_prefix(served, editor_page, monkeypatch):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/x/y")
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/ui", "/ui/", "/ui/index.html", "/x/y/ui", "/x/y/ui/", "/x/y/ui/index.html"):
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 200, path
        assert response.text == INDEX.replace("<head>", "<head>" + META, 1), path
        assert response.headers["content-type"].startswith("text/html"), path
    for path in ("/x/y/ui/assets/app.js", "/x/y/assets/app.js", "/assets/app.js"):
        assert client.get(path).text == "console.log('editor')", path


def test_with_a_base_path_a_page_without_a_head_starts_with_the_meta_tag(served, editor_files, monkeypatch):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/x/y")
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/ui/", "/x/y/ui/"):
        assert client.get(path, follow_redirects=False).text == META + "<html>editor</html>", path


REPO = Path(__file__).resolve().parents[2]


def _desktop_policy() -> str:
    conf = json.loads((REPO / "flowfile_frontend" / "src-tauri" / "tauri.conf.json").read_text(encoding="utf-8"))
    return conf["app"]["security"]["csp"]


@pytest.mark.parametrize("prefix", ["", "/x/y"])
def test_the_editor_s_page_is_sent_with_the_desktop_s_content_security_policy(
    prefix, served, editor_page, monkeypatch
):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, prefix)
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/ui", "/ui/", "/ui/index.html"):
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 200, path
        assert response.headers["content-security-policy"] == _desktop_policy(), path


def test_nginx_sends_the_desktop_s_content_security_policy_with_the_editor_s_page():
    conf = (REPO / "flowfile_frontend" / "nginx.conf").read_text(encoding="utf-8")
    page = re.search(r"location / \{(.*?)\}", conf, re.DOTALL).group(1)
    policy = re.search(r'add_header Content-Security-Policy "([^"]*)" always;', page)

    assert policy is not None
    assert policy.group(1) == _desktop_policy()


def test_with_a_base_path_a_route_answers_under_api_with_or_without_the_prefix(served, editor_page, monkeypatch):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/x/y")
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/single_mode", "/api/single_mode", "/x/y/api/single_mode", "/x/y/single_mode"):
        assert client.get(path).status_code == 200, path
    assert client.get("/x/yz/api/single_mode").status_code == 404


@pytest.mark.parametrize(
    "value,normalised",
    [("", ""), ("/", ""), ("/x/y", "/x/y"), ("x/y", "/x/y"), ("/x/y/", "/x/y"), ("/a.b/c_d~e-f", "/a.b/c_d~e-f")],
)
def test_the_base_path_is_one_leading_slash_and_no_trailing_one(value, normalised, monkeypatch):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, value)

    assert web.base_path() == normalised


def test_no_base_path_variable_is_no_base_path(monkeypatch):
    monkeypatch.delenv(web.BASE_PATH_VARIABLE, raising=False)

    assert web.base_path() == ""


@pytest.mark.parametrize(
    "value",
    ["/a/../b", "/..", "/a/./b", "/a//b", "//a", "/a b", "/a?b", "/a#b", "/a%2fb", "http://h/a", '/a"b', "/a<b"],
)
def test_a_base_path_that_is_not_a_plain_path_refuses_to_start(value, served, editor_page, monkeypatch, capsys):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, value)

    with pytest.raises(SystemExit) as exited:
        web.start_server(open_browser=False)

    assert exited.value.code == 2
    assert "host" not in served
    assert not hasattr(served["app"].state, "worker_path")
    err = capsys.readouterr().err
    assert "FLOWFILE_BASE_PATH" in err
    assert len(err.strip().splitlines()) == 1


@pytest.mark.parametrize(
    "path,location",
    [
        ("/ui/flows", "./"),
        ("/ui/flows/1", "../"),
        ("/ui/foo/", "../"),
        ("/ui/a/b/c", "../../"),
        ("/ui/assets/missing.js", "../"),
        ("/x/y/ui/flows/1", "../"),
        ("/x/y/api/ui/foo/", "../"),
    ],
)
def test_a_path_below_the_editor_that_is_no_file_of_it_goes_back_to_its_root(
    path, location, served, editor_page, monkeypatch
):
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/x/y")
    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    response = client.get(path, follow_redirects=False)

    assert response.status_code == 307
    assert response.headers["location"] == location
    assert urljoin(path, location) == path[: path.index("/ui/") + 4]


def _with_a_core_route(app: FastAPI) -> None:
    """Puts core's catalog routes, which all begin with ``/catalog``, on ``app``."""
    app.include_router(catalog_router)


@pytest.mark.parametrize(
    "value,address",
    [
        ("/ui", "/ui"),
        ("/assets/x", "/assets"),
        ("/catalog", "/catalog"),
        ("/api/catalog/7", "/catalog"),
        ("/docs", "/docs"),
    ],
)
def test_a_base_path_that_begins_like_one_of_the_server_s_addresses_refuses_to_start(
    value, address, served, editor_page, monkeypatch, capsys
):
    _with_a_core_route(served["app"])
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, value)
    worker_url = settings.WORKER_URL

    with pytest.raises(SystemExit) as exited:
        web.start_server(open_browser=False)

    assert exited.value.code == 2
    assert "host" not in served
    assert settings.WORKER_URL == worker_url
    assert not hasattr(served["app"].state, "worker_path")
    err = capsys.readouterr().err
    assert "FLOWFILE_BASE_PATH" in err
    assert address in err
    assert len(err.strip().splitlines()) == 1


def test_extend_app_refuses_a_base_path_like_one_of_the_app_s_addresses_and_leaves_the_app_alone(
    editor_page, monkeypatch
):
    app = FastAPI()
    _with_a_core_route(app)
    routes = list(app.routes)
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/catalog/x")

    with pytest.raises(ValueError, match="FLOWFILE_BASE_PATH"):
        web.extend_app(app)

    assert app.routes == routes
    assert app.user_middleware == []


def _with_an_api_route(app: FastAPI) -> None:
    """Puts on ``app`` a route whose own path begins with ``/api``, as core's ``/api/data/{slug}`` does."""

    @app.get("/api/data/{slug}")
    async def data(slug: str) -> str:
        return slug


def test_the_base_path_api_refuses_to_start_on_a_server_with_a_route_under_api(
    served, editor_page, monkeypatch, capsys
):
    _with_an_api_route(served["app"])
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/api")

    with pytest.raises(SystemExit) as exited:
        web.start_server(open_browser=False)

    assert exited.value.code == 2
    assert "host" not in served
    err = capsys.readouterr().err
    assert "FLOWFILE_BASE_PATH /api" in err
    assert "address /api," in err
    assert len(err.strip().splitlines()) == 1


def test_a_base_path_below_api_reaches_a_route_under_api_with_or_without_the_prefix(served, editor_page, monkeypatch):
    _with_an_api_route(served["app"])
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, "/api/core/7")

    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    for path in ("/api/core/7/api/api/data/x", "/api/api/data/x"):
        response = client.get(path)
        assert (response.status_code, response.json()) == (200, "x"), path


@pytest.mark.parametrize("value", ["/x/y", "/api", "/api/core/7", "/core/7"])
def test_a_base_path_that_begins_like_none_of_the_server_s_addresses_is_served(value, served, editor_page, monkeypatch):
    _with_a_core_route(served["app"])
    monkeypatch.setenv(web.BASE_PATH_VARIABLE, value)

    web.start_server(open_browser=False)
    client = TestClient(served["app"])

    assert served["port"] == 63578
    assert f'content="{value}"' in client.get(f"{value}/ui/").text
    for path in (f"{value}/api/single_mode", "/api/single_mode", "/single_mode"):
        assert client.get(path).status_code == 200, path
