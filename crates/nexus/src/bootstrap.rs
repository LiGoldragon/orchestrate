//! The Nexus bootstrap every Nexus starts with (`nexus_serving::NexusBootstrap`)
//! names the Place, the admission and the paired translator; Orchestrate
//! checks it before it has any effect.

use nexus_serving::NexusBootstrap;

/// Why a Nexus bootstrap is refused before it has any effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BootstrapRefusal {
    UnsafePlaceName(String),
    RelativePlace(String),
    UnnormalizedPlace(String),
    PairedUserNotEffectiveUser,
    InvalidAdmission,
}

impl std::fmt::Display for BootstrapRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "bootstrap refused: {self:?}")
    }
}

impl std::error::Error for BootstrapRefusal {}

/// A bootstrap that names a prepared Place, checked before any effect.
pub trait Validating {
    fn validated(&self, effective_user: i64) -> Result<(), BootstrapRefusal>;
}

/// A path written as text is absolute and normal: it starts at the root and
/// holds no empty, current or parent step.
trait Normalized {
    fn is_normalized_absolute(&self) -> bool;
}

impl Normalized for str {
    fn is_normalized_absolute(&self) -> bool {
        self.starts_with('/')
            && !self.contains('\0')
            && (self == "/"
                || self[1..]
                    .split('/')
                    .all(|segment| !segment.is_empty() && segment != "." && segment != ".."))
    }
}

impl Validating for NexusBootstrap {
    fn validated(&self, effective_user: i64) -> Result<(), BootstrapRefusal> {
        nexus_exchange::ValidAdmission::try_from(&self.admission)
            .map_err(|_| BootstrapRefusal::InvalidAdmission)?;
        translator::placement::validate_place_name(&self.place.place_name.0)
            .map_err(|_| BootstrapRefusal::UnsafePlaceName(self.place.place_name.0.clone()))?;
        for path in [&self.place.runtime.0, &self.place.state.0] {
            if !std::path::Path::new(path).is_absolute() {
                return Err(BootstrapRefusal::RelativePlace(path.clone()));
            }
            if !path.is_normalized_absolute() {
                return Err(BootstrapRefusal::UnnormalizedPlace(path.clone()));
            }
        }
        if self.peer_identity.user_id.0 != effective_user {
            return Err(BootstrapRefusal::PairedUserNotEffectiveUser);
        }
        Ok(())
    }
}
