use cfg_aliases::cfg_aliases;

fn main() {
    // Convenience aliases
    cfg_aliases! {
        wasm_browser: { all(target_family = "wasm", target_os = "unknown") },
        dht: { all(feature = "dht", not(all(target_family = "wasm", not(target_os = "wasi")))) },
        relays: { feature = "relays" },
        client: {
            any(
                all(
                    not(all(target_family = "wasm", not(target_os = "wasi"))),
                    any(feature = "dht", feature = "relays")
                ),
                all(
                    all(target_family = "wasm", not(target_os = "wasi")),
                    feature = "relays"
                )
            )
        },
    }
}
