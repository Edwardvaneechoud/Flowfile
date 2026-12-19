//! Checks the size and place the renderer asks for a pop-out window, so none opens off screen.
//! All values are logical pixels.

use serde::Deserialize;

pub const DEFAULT_WIDTH: f64 = 1100.0;
pub const DEFAULT_HEIGHT: f64 = 800.0;
pub const DEFAULT_MIN_WIDTH: f64 = 720.0;
pub const DEFAULT_MIN_HEIGHT: f64 = 500.0;

const SMALLEST: f64 = 200.0;
const LARGEST: f64 = 10_000.0;
const FARTHEST: f64 = 100_000.0;
/// How much of a window a monitor must show across, so it can be found and dragged back.
const VISIBLE_WIDTH: f64 = 100.0;
/// How far below its top edge a window must stay on a monitor: its title bar.
const VISIBLE_TITLE_BAR: f64 = 40.0;

/// What the renderer sends with an open; every field may be left out.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeometryRequest {
    pub width: Option<f64>,
    pub height: Option<f64>,
    pub min_width: Option<f64>,
    pub min_height: Option<f64>,
    pub x: Option<f64>,
    pub y: Option<f64>,
}

/// A rectangle in logical pixels: a window or a monitor's work area.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rect {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

/// The geometry a pop-out window is built with.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Geometry {
    pub width: f64,
    pub height: f64,
    pub min_width: f64,
    pub min_height: f64,
    pub position: Option<(f64, f64)>,
}

fn size_or(value: Option<f64>, default: f64) -> f64 {
    match value {
        Some(v) if v.is_finite() => v.clamp(SMALLEST, LARGEST),
        _ => default,
    }
}

fn coordinate(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && v.abs() <= FARTHEST)
}

/// Defaults for missing or non-finite values, sizes clamped and never below the minimum, and a
/// place only when both coordinates are usable.
pub fn sanitize(request: &GeometryRequest) -> Geometry {
    let min_width = size_or(request.min_width, DEFAULT_MIN_WIDTH);
    let min_height = size_or(request.min_height, DEFAULT_MIN_HEIGHT);
    let width = size_or(request.width, DEFAULT_WIDTH).max(min_width);
    let height = size_or(request.height, DEFAULT_HEIGHT).max(min_height);
    let position = coordinate(request.x).zip(coordinate(request.y));
    Geometry {
        width,
        height,
        min_width,
        min_height,
        position,
    }
}

/// True when one monitor shows the window's title bar and at least a strip of its width.
pub fn is_visible(window: Rect, monitors: &[Rect]) -> bool {
    monitors.iter().any(|monitor| {
        let left = window.x.max(monitor.x);
        let right = (window.x + window.width).min(monitor.x + monitor.width);
        let across = right - left;
        let title_on_screen =
            window.y >= monitor.y && window.y + VISIBLE_TITLE_BAR <= monitor.y + monitor.height;
        title_on_screen && across >= VISIBLE_WIDTH.min(window.width)
    })
}

/// A monitor's work area in logical pixels and its scale factor.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Monitor {
    pub area: Rect,
    pub scale: f64,
}

/// Whether a remembered place may be restored: it is visible, and a logical position is unambiguous
/// (a global logical space, as on macOS, or one scale factor on every monitor).
pub fn may_restore(window: Rect, monitors: &[Monitor], logical_space_is_global: bool) -> bool {
    let one_scale = monitors
        .windows(2)
        .all(|pair| (pair[0].scale - pair[1].scale).abs() < 1e-6);
    let areas: Vec<Rect> = monitors.iter().map(|monitor| monitor.area).collect();
    (logical_space_is_global || one_scale) && is_visible(window, &areas)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(width: f64, height: f64) -> GeometryRequest {
        GeometryRequest {
            width: Some(width),
            height: Some(height),
            ..Default::default()
        }
    }

    fn rect(x: f64, y: f64, width: f64, height: f64) -> Rect {
        Rect {
            x,
            y,
            width,
            height,
        }
    }

    #[test]
    fn nothing_asked_is_todays_window() {
        assert_eq!(
            sanitize(&GeometryRequest::default()),
            Geometry {
                width: DEFAULT_WIDTH,
                height: DEFAULT_HEIGHT,
                min_width: DEFAULT_MIN_WIDTH,
                min_height: DEFAULT_MIN_HEIGHT,
                position: None,
            }
        );
    }

    #[test]
    fn a_kinds_own_size_and_minimum_are_kept() {
        let geometry = sanitize(&GeometryRequest {
            width: Some(440.0),
            height: Some(760.0),
            min_width: Some(360.0),
            min_height: Some(480.0),
            x: Some(20.0),
            y: Some(-30.0),
        });
        assert_eq!(geometry.width, 440.0);
        assert_eq!(geometry.height, 760.0);
        assert_eq!(geometry.min_width, 360.0);
        assert_eq!(geometry.min_height, 480.0);
        assert_eq!(geometry.position, Some((20.0, -30.0)));
    }

    #[test]
    fn a_size_never_goes_below_the_minimum() {
        let geometry = sanitize(&request(300.0, 300.0));
        assert_eq!(geometry.width, DEFAULT_MIN_WIDTH);
        assert_eq!(geometry.height, DEFAULT_MIN_HEIGHT);
    }

    #[test]
    fn numbers_that_are_not_sizes_fall_back_or_are_clamped() {
        let geometry = sanitize(&GeometryRequest {
            width: Some(f64::NAN),
            height: Some(f64::INFINITY),
            min_width: Some(-5.0),
            min_height: Some(1e9),
            ..Default::default()
        });
        assert_eq!(geometry.min_width, SMALLEST);
        assert_eq!(geometry.min_height, LARGEST);
        assert_eq!(geometry.width, DEFAULT_WIDTH);
        assert_eq!(geometry.height, LARGEST);
    }

    #[test]
    fn a_place_needs_two_usable_coordinates() {
        let only_x = GeometryRequest {
            x: Some(10.0),
            ..Default::default()
        };
        assert_eq!(sanitize(&only_x).position, None);
        let not_finite = GeometryRequest {
            x: Some(f64::NAN),
            y: Some(10.0),
            ..Default::default()
        };
        assert_eq!(sanitize(&not_finite).position, None);
        let too_far = GeometryRequest {
            x: Some(1e7),
            y: Some(10.0),
            ..Default::default()
        };
        assert_eq!(sanitize(&too_far).position, None);
    }

    #[test]
    fn a_window_on_a_monitor_is_visible() {
        let monitors = [rect(0.0, 0.0, 1440.0, 900.0)];
        assert!(is_visible(rect(100.0, 100.0, 440.0, 760.0), &monitors));
        assert!(is_visible(rect(1300.0, 0.0, 440.0, 760.0), &monitors));
        assert!(is_visible(rect(-300.0, 50.0, 440.0, 760.0), &monitors));
    }

    #[test]
    fn a_window_off_every_monitor_is_not() {
        let monitors = [rect(0.0, 0.0, 1440.0, 900.0)];
        assert!(!is_visible(rect(2000.0, 100.0, 440.0, 760.0), &monitors));
        assert!(!is_visible(rect(1400.0, 100.0, 440.0, 760.0), &monitors));
        assert!(!is_visible(rect(100.0, -50.0, 440.0, 760.0), &monitors));
        assert!(!is_visible(rect(100.0, 880.0, 440.0, 760.0), &monitors));
        assert!(!is_visible(rect(100.0, 100.0, 440.0, 760.0), &[]));
    }

    #[test]
    fn a_second_monitor_counts() {
        let monitors = [
            rect(0.0, 0.0, 1440.0, 900.0),
            rect(1440.0, -200.0, 1920.0, 1080.0),
        ];
        assert!(is_visible(rect(2000.0, -100.0, 440.0, 760.0), &monitors));
        assert!(!is_visible(rect(4000.0, -100.0, 440.0, 760.0), &monitors));
    }

    fn monitor(x: f64, width: f64, scale: f64) -> Monitor {
        Monitor {
            area: rect(x, 0.0, width, 900.0),
            scale,
        }
    }

    #[test]
    fn a_place_is_restored_on_monitors_of_one_scale() {
        let monitors = [monitor(0.0, 1440.0, 1.5), monitor(1440.0, 1920.0, 1.5)];
        let window = rect(1600.0, 100.0, 440.0, 760.0);
        assert!(may_restore(window, &monitors, false));
        assert!(!may_restore(rect(4000.0, 100.0, 440.0, 760.0), &monitors, false));
    }

    #[test]
    fn mixed_scales_leave_the_place_to_the_os_except_in_a_global_logical_space() {
        let monitors = [monitor(0.0, 1440.0, 2.0), monitor(1440.0, 1920.0, 1.0)];
        let window = rect(1600.0, 100.0, 440.0, 760.0);
        assert!(!may_restore(window, &monitors, false));
        assert!(may_restore(window, &monitors, true));
    }
}
