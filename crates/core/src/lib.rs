//! auriga's runtime: the [`SessionManager`], the [`Driver`]/[`Live`] traits every provider
//! implements, approval [`policy`], and the child-process [`env`].

pub mod clock;
pub mod direnv;
pub mod driver;
pub mod env;
pub mod error;
pub mod images;
pub mod manager;
pub mod policy;
pub mod summary;

pub use driver::{
    Driver, DriverEvent, Live, Opened, ProbeSpec, SessionSpec, Setting, StrictCheck, StrictOpened,
};
pub use error::CoreError;
pub use manager::{ManagerConfig, SessionManager};
