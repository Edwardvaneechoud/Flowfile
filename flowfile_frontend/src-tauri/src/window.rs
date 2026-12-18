use std::sync::Arc;
use std::time::Duration;

use tauri::{AppHandle, Emitter, EventTarget, Manager, WebviewWindow, WindowEvent};

use crate::popout::{self, PopoutRef, Registration};
use crate::popout_geometry::{self, GeometryRequest, Monitor, Rect};
use crate::state::AppState;

const POPOUT_DESTROY_DELAY: Duration = Duration::from_millis(500);
/// Focus moving between two of the app's windows reports a blur first; wait it out before deciding.
const APP_BLUR_DELAY: Duration = Duration::from_millis(150);

/// Hide the loading window and reveal the main window. Idempotent.
pub fn show_main(app: &AppHandle) {
    if let Some(loading) = app.get_webview_window("loading") {
        let _ = loading.close();
    }
    if let Some(main) = app.get_webview_window("main") {
        let _ = main.show();
        let _ = main.set_focus();
    }
}

/// Surface an error in the loading window — the renderer-side script listens
/// for `services-status` events and renders the message.
pub fn show_error(app: &AppHandle, message: impl Into<String>) {
    let payload = serde_json::json!({
        "status": "error",
        "error": message.into(),
    });
    let _ = app.emit("services-status", payload);
}

/// Open a flow's pop-out window of one kind, or focus it when it is already open. It loads the same
/// renderer as the main window, with the same ports injected, on the route the renderer passes as
/// `hash` (`#/notebook?flow=4`): the shell knows neither kinds nor routes. The window gets the next
/// `popout-<kind>-<seq>` label and a registry entry; `capabilities/popout.json` grants every
/// `popout-*` window a reduced permission set. Its size and place come from the renderer
/// (`geometry`), checked here; a place no monitor shows is dropped and the OS places the window.
pub fn open_popout_window(
    app: &AppHandle,
    kind: &str,
    flow_id: i64,
    hash: &str,
    title: &str,
    geometry: &GeometryRequest,
) -> Result<(), String> {
    popout::validate_kind(kind)?;
    if !hash.starts_with("#/") {
        return Err(format!("'{hash}' is not a renderer route"));
    }
    let state = app.state::<Arc<AppState>>();
    let registration = {
        let mut popouts = state.popouts.lock();
        match popouts.find_or_register(kind, flow_id) {
            // Its window is gone and its close is not reported yet: a stale entry, replaced.
            Registration::Existing(label)
                if !popouts.is_building(&label) && app.get_webview_window(&label).is_none() =>
            {
                popouts.remove(&label);
                popouts.find_or_register(kind, flow_id)
            }
            registration => registration,
        }
    };
    let label = match registration {
        Registration::Existing(label) => {
            // Open, or still being built by a concurrent open: focus what is there, never a second one.
            if let Some(existing) = app.get_webview_window(&label) {
                let _ = existing.show();
                let _ = existing.set_focus();
            }
            return Ok(());
        }
        Registration::New(label) => label,
    };
    let ports = *state.ports.lock();
    let geometry = popout_geometry::sanitize(geometry);
    // It opens from the active app, so a window that stays above the app starts on top.
    let on_top = popout::stays_above_app(kind);
    let mut builder = crate::build_app_window(app, &label, &format!("index.html{hash}"), ports)
        .title(title)
        .inner_size(geometry.width, geometry.height)
        .min_inner_size(geometry.min_width, geometry.min_height)
        .always_on_top(on_top)
        .visible(true);
    if let Some((x, y)) = geometry.position {
        let window = Rect {
            x,
            y,
            width: geometry.width,
            height: geometry.height,
        };
        if popout_geometry::may_restore(window, &monitors(app), cfg!(target_os = "macos")) {
            builder = builder.position(x, y);
        }
    }
    let built = builder.build();
    let window = match built {
        Ok(window) => window,
        Err(err) => {
            state.popouts.lock().remove(&label);
            return Err(err.to_string());
        }
    };
    {
        let mut popouts = state.popouts.lock();
        popouts.mark_built(&label);
        popouts.mark_applied(&label, on_top);
    }

    // Every close lands here: the window's close button, Return, Bring back and `main` closing.
    let handle = app.clone();
    window.on_window_event(move |event| match event {
        WindowEvent::CloseRequested { api, .. } => {
            if let Some(window) = handle.get_webview_window(&label) {
                api.prevent_close();
                retire_popout_window(&handle, window);
            }
        }
        WindowEvent::Destroyed => report_popout_closed(&handle, &label),
        _ => {}
    });
    Ok(())
}

/// Every monitor's work area in logical pixels, with its scale factor.
fn monitors(app: &AppHandle) -> Vec<Monitor> {
    app.available_monitors()
        .unwrap_or_default()
        .iter()
        .map(|monitor| {
            let scale = monitor.scale_factor().max(f64::EPSILON);
            let area = monitor.work_area();
            Monitor {
                area: Rect {
                    x: f64::from(area.position.x) / scale,
                    y: f64::from(area.position.y) / scale,
                    width: f64::from(area.size.width) / scale,
                    height: f64::from(area.size.height) / scale,
                },
                scale,
            }
        })
        .collect()
}

/// Hide a closing pop-out at once and destroy it a moment later. Destroying a WKWebView that still
/// had a display refresh queued crashed the app (macOS 26: `ScrollingTree::takePendingScrollUpdates`
/// on the page just closed); hidden, it stops drawing first. The close is reported now, so the
/// designer and a new pop-out of the same flow never meet the window on its way out.
fn retire_popout_window(app: &AppHandle, window: WebviewWindow) {
    let _ = window.hide();
    report_popout_closed(app, window.label());
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(POPOUT_DESTROY_DELAY).await;
        let _ = window.destroy();
    });
}

/// The designer's stub needs the close, reported once, under the flow id the window carries by then.
fn report_popout_closed(app: &AppHandle, label: &str) {
    let removed = app.state::<Arc<AppState>>().popouts.lock().remove(label);
    if let Some(closed) = removed {
        let _ = app.emit_to(
            EventTarget::webview_window("main"),
            "popout-window-closed",
            closed,
        );
    }
}

fn popout_window(app: &AppHandle, kind: &str, flow_id: i64) -> Option<WebviewWindow> {
    let label = app
        .state::<Arc<AppState>>()
        .popouts
        .lock()
        .find(kind, flow_id)?;
    app.get_webview_window(&label)
}

pub fn focus_popout_window(app: &AppHandle, kind: &str, flow_id: i64) {
    if let Some(window) = popout_window(app, kind, flow_id) {
        let _ = window.show();
        let _ = window.set_focus();
    }
}

pub fn close_popout_window(app: &AppHandle, kind: &str, flow_id: i64) {
    if let Some(window) = popout_window(app, kind, flow_id) {
        let _ = window.close();
    }
}

/// The calling pop-out's "Return to designer", by its label: `main` reopens its panel on the flow
/// the registry says that window hosts (`popout-window-returned`) and comes to the front, then the
/// window closes (its close request still reports the close). An unregistered window is refused.
pub fn return_popout_window(app: &AppHandle, label: &str) -> Result<(), String> {
    let returned = app
        .state::<Arc<AppState>>()
        .popouts
        .lock()
        .get(label)
        .cloned()
        .ok_or_else(|| format!("window '{label}' is not a pop-out window"))?;
    let _ = app.emit_to(
        EventTarget::webview_window("main"),
        "popout-window-returned",
        returned,
    );
    if let Some(main) = app.get_webview_window("main") {
        let _ = main.show();
        let _ = main.set_focus();
    }
    if let Some(window) = app.get_webview_window(label) {
        let _ = window.close();
    }
    Ok(())
}

/// The calling pop-out's flow moved to another id (a Save As): the label stays, the registry
/// follows (refusing a flow another window of that kind hosts) and `main` moves its mark
/// (`popout-window-rekeyed`).
pub fn rekey_popout_window(app: &AppHandle, label: &str, to: i64) -> Result<(), String> {
    let before = app
        .state::<Arc<AppState>>()
        .popouts
        .lock()
        .rekey(label, to)?;
    let _ = app.emit_to(
        EventTarget::webview_window("main"),
        "popout-window-rekeyed",
        serde_json::json!({ "kind": before.kind, "from": before.flow_id, "to": to }),
    );
    Ok(())
}

/// The designer's message to the window hosting `(kind, flow_id)` (a selection to follow), emitted to
/// that window alone. No window for the pair is an error, so the caller knows nothing heard it.
pub fn post_to_popout_window(
    app: &AppHandle,
    kind: &str,
    flow_id: i64,
    message: serde_json::Value,
) -> Result<(), String> {
    popout::validate_kind(kind)?;
    let label = app
        .state::<Arc<AppState>>()
        .popouts
        .lock()
        .find(kind, flow_id)
        .ok_or_else(|| format!("no {kind} window hosts flow {flow_id}"))?;
    app.emit_to(
        EventTarget::webview_window(label),
        "popout-message",
        message,
    )
    .map_err(|e| e.to_string())
}

/// The calling pop-out listens now, so `main` answers with what the window should show (a message
/// emitted before a window listens is lost). An unregistered window is refused.
pub fn popout_window_ready(app: &AppHandle, label: &str) -> Result<(), String> {
    let ready = app
        .state::<Arc<AppState>>()
        .popouts
        .lock()
        .get(label)
        .cloned()
        .ok_or_else(|| format!("window '{label}' is not a pop-out window"))?;
    app.emit_to(
        EventTarget::webview_window("main"),
        "popout-window-ready",
        ready,
    )
    .map_err(|e| e.to_string())
}

/// What the calling pop-out hosts, by its label; an unregistered window (`main`) is refused.
fn calling_popout(app: &AppHandle, label: &str) -> Result<PopoutRef, String> {
    app.state::<Arc<AppState>>()
        .popouts
        .lock()
        .get(label)
        .cloned()
        .ok_or_else(|| format!("window '{label}' is not a pop-out window"))
}

/// Pin the calling pop-out above every app, or stop. Unpinned, a kind that stays above the app
/// still floats while the app is active (`popout::floats`). Commands are not capability-gated and
/// no capability grants `set-always-on-top`, so this acts on the caller only and only on a pop-out.
pub fn set_popout_always_on_top(
    app: &AppHandle,
    window: &tauri::Window,
    pinned: bool,
) -> Result<(), String> {
    let label = window.label();
    let app_active = app_is_active(app);
    let state = app.state::<Arc<AppState>>();
    let (before, change) = {
        let mut popouts = state.popouts.lock();
        let before = popouts.set_pinned(label, pinned)?;
        (before, popouts.float_change(label, app_active))
    };
    if let Some(on_top) = change {
        if let Err(err) = window.set_always_on_top(on_top) {
            let _ = state.popouts.lock().set_pinned(label, before);
            return Err(err.to_string());
        }
        state.popouts.lock().mark_applied(label, on_top);
    }
    Ok(())
}

/// Whether one of the app's windows has the focus.
fn app_is_active(app: &AppHandle) -> bool {
    app.webview_windows()
        .values()
        .any(|window| window.is_focused().unwrap_or(false))
}

/// Give each pop-out the always-on-top value `popout::floats` asks for now, where it changed.
fn apply_floating(app: &AppHandle, app_active: bool) {
    let state = app.state::<Arc<AppState>>();
    let changes = state.popouts.lock().float_changes(app_active);
    for (label, on_top) in changes {
        if let Some(window) = app.get_webview_window(&label) {
            // Wayland may refuse; recorded anyway so focus churn does not retry it.
            let _ = window.set_always_on_top(on_top);
        }
        state.popouts.lock().mark_applied(&label, on_top);
    }
}

/// One of the app's windows gained or lost the focus. A gain makes the app active at once; a loss
/// is checked again after `APP_BLUR_DELAY`, since focus moving to another of its windows blurs first.
pub fn app_focus_changed(app: &AppHandle, focused: bool) {
    if focused {
        apply_floating(app, true);
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(APP_BLUR_DELAY).await;
        let app_active = app_is_active(&app);
        apply_floating(&app, app_active);
    });
}

/// The calling pop-out's message to the designer (`popout-command` on `main`, carrying what the
/// registry says the window hosts), and with `focus` `main` comes to the front as on a Return. A
/// window that stays above the app then takes the focus back, so its keyboard is not taken away.
/// The message must be an object with a string `type`; what it asks is the receiver's to check.
pub fn post_to_main_window(
    app: &AppHandle,
    label: &str,
    message: serde_json::Value,
    focus: bool,
) -> Result<(), String> {
    let from = calling_popout(app, label)?;
    if !message
        .get("type")
        .is_some_and(serde_json::Value::is_string)
    {
        return Err("a message to the designer is an object with a string 'type'".into());
    }
    app.emit_to(
        EventTarget::webview_window("main"),
        "popout-command",
        serde_json::json!({ "ref": from, "message": message }),
    )
    .map_err(|e| e.to_string())?;
    if focus {
        if let Some(main) = app.get_webview_window("main") {
            let _ = main.show();
            let _ = main.set_focus();
        }
        if popout::stays_above_app(&from.kind) {
            if let Some(window) = app.get_webview_window(label) {
                let _ = window.set_focus();
            }
        }
    }
    Ok(())
}

/// The pop-out windows open right now, by kind then flow id.
pub fn popout_windows(app: &AppHandle) -> Vec<PopoutRef> {
    let listed = app.state::<Arc<AppState>>().popouts.lock().list();
    listed
        .into_iter()
        .filter(|(label, _)| app.get_webview_window(label).is_some())
        .map(|(_, popout)| popout)
        .collect()
}

/// Close every pop-out window, registered or not: the main window is closing and the sidecars go
/// with it, so a window left open would sit on a dead backend and keep the app alive.
pub fn close_popout_windows(app: &AppHandle) {
    for (label, window) in app.webview_windows() {
        if popout::is_popout_label(&label) {
            let _ = window.close();
        }
    }
}
