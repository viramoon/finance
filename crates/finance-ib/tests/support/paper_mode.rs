use finance_ib::{Error, IbAccountMode, IbConfig, Result};

pub fn require_paper(config: Result<IbConfig>) -> Result<IbConfig> {
    let config = config?;
    if config.account_mode != IbAccountMode::Paper {
        return Err(Error::Config("IB_TEST_REQUIRES_PAPER".into()));
    }
    Ok(config)
}
