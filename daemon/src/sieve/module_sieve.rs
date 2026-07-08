//! Module-lifecycle SIEVE wrapper (base spec §5.1). Re-derived from V3.

use crate::sieve::Sieve;
use crate::types::ModuleType;

pub struct ModuleMetadata {
    pub name: String,
    pub module_type: ModuleType,
}

pub struct ModuleSieve(pub Sieve<String, ModuleMetadata>);

impl ModuleSieve {
    pub fn new(capacity: usize) -> Self {
        Self(Sieve::new(capacity))
    }

    pub fn insert(&mut self, meta: ModuleMetadata) {
        let name = meta.name.clone();
        self.0.insert(name, meta);
    }

    pub fn touch(&mut self, name: &str) {
        self.0.touch(&name.to_string());
    }

    pub fn update_type(&mut self, name: &str, module_type: ModuleType) {
        if let Some(meta) = self.0.get_mut(&name.to_string()) {
            meta.module_type = module_type;
        }
    }

    pub fn is_full(&self) -> bool {
        self.0.is_full()
    }

    pub fn eviction_count(&self) -> u64 {
        self.0.eviction_count
    }

    /// Evict the LRU demand module. Returns the module name and its metadata.
    pub fn evict_lru_demand(&mut self) -> Option<(String, ModuleMetadata)> {
        self.0.evict_lru_where(|_, meta| meta.module_type == ModuleType::Demand)
    }
}
