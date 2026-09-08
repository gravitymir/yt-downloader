//! Embed the app icon (assets/icon.ico) into the Windows executable so it shows
//! on the taskbar, in Explorer, and on any pinned shortcut.
fn main() {
    #[cfg(windows)]
    {
        println!("cargo:rerun-if-changed=assets/icon.ico");
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/icon.ico");
        if let Err(e) = res.compile() {
            // Don't fail the build if the resource compiler is unavailable — the
            // binary just won't carry an embedded icon.
            println!("cargo:warning=could not embed icon: {e}");
        }
    }
}
