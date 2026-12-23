//! `run/hydra.toml` has to carry every mainnet activation point: the code has
//! none of its own, and an unset one means the rule is never activated.

use cfx_config::Configuration;
use clap::{Arg, ArgAction, Command};

fn mainnet() -> Configuration {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../run/hydra.toml");
    let flag = |name: &'static str| {
        Arg::new(name).long(name).action(ArgAction::SetTrue)
    };
    let matches = Command::new("mainnet-config")
        .arg(Arg::new("config").long("config").num_args(1))
        .args([flag("archive"), flag("full"), flag("light")])
        .try_get_matches_from(["mainnet-config", "--config", path])
        .unwrap();
    Configuration::parse(&matches).unwrap()
}

#[test]
fn every_mainnet_hardfork_is_scheduled() {
    let conf = mainnet();
    let params = conf.common_params();

    let n = &params.transition_numbers;
    assert_eq!(n.cip43a, 92_060_600);
    assert_eq!(n.cip94n, 133_800_000);
    assert_eq!(n.cip105, 133_800_000);
    assert_eq!(n.cip_sigma_fix, 137_740_000);
    assert_eq!(n.cip107, 188_900_000);
    assert_eq!(n.cip118, 188_900_000);
    assert_eq!(n.cip119, 188_900_000);
    assert_eq!(n.cip137, 247_480_000);
    assert_eq!(n.cancun_opcodes, 247_480_000);

    let h = &params.transition_heights;
    assert_eq!(h.cip76, 36_935_000);
    assert_eq!(h.cip94h, 56_800_000);
    assert_eq!(h.cip112, 79_050_000);
    assert_eq!(h.cip1559, 101_900_000);
    assert_eq!(h.cip130, 101_900_000);
    assert_eq!(h.cip_c2_fix, 118_580_000);
    assert_eq!(h.cip7702, 129_680_000);
    assert_eq!(h.cip166, 155_140_000);
    assert_eq!(h.cip176, 155_140_000);

    let raw = &conf.raw_conf;
    assert_eq!(raw.cip113_transition_height, 79_050_000);
    assert_eq!(raw.pos_reference_enable_height, 37_400_000);
    assert_eq!(raw.pos_cip99_transition_view, 330_000);
    assert_eq!(raw.pos_fix_cip99_transition_view, 360_900);
    assert!(raw.pos_refuse_equal_disputes);
    assert_eq!(raw.pos_cip136_transition_view, 1_684_080);
    assert_eq!(raw.pos_cip156_transition_view, 2_754_720);
    assert_eq!(raw.pos_cip173_transition_view, 3_749_400);
    // Refuses a term length that does not divide the activation views.
    conf.pos_state_config();
}
