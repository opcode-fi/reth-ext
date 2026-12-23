use hashbrown::HashMap;
use std::hash::Hash;
use std::sync::Arc;

const LEAST_FOLD: usize = 4096;
const FOLD_SHARE: usize = 32;

#[derive(Clone, Debug)]
pub struct Layered<K, V> {
    base: Arc<HashMap<K, V>>,
    recent: HashMap<K, V>,
    recent_only: usize,
}

impl<K, V> Default for Layered<K, V> {
    fn default() -> Self {
        Self {
            base: Arc::default(),
            recent: HashMap::default(),
            recent_only: 0,
        }
    }
}

impl<K: Eq + Hash + Clone, V: Clone> Layered<K, V> {
    pub fn get(&self, key: &K) -> Option<&V> {
        self.recent.get(key).or_else(|| self.base.get(key))
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    pub fn insert(&mut self, key: K, value: V) {
        if !self.contains_key(&key) {
            self.recent_only += 1;
        }
        self.recent.insert(key, value);
    }

    pub fn update_known(&mut self, key: &K, value: &V) {
        if self.contains_key(key) {
            self.recent.insert(key.clone(), value.clone());
        }
    }

    pub fn len(&self) -> usize {
        self.base.len() + self.recent_only
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.base
            .iter()
            .filter(|(key, _)| !self.recent.contains_key(*key))
            .chain(&self.recent)
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, value)| value)
    }

    pub fn is_deep(&self) -> bool {
        self.recent.len() > LEAST_FOLD.max(self.base.len() / FOLD_SHARE)
    }

    pub fn fold(&mut self) {
        let mut base = HashMap::clone(&self.base);
        base.extend(std::mem::take(&mut self.recent));
        self.base = Arc::new(base);
        self.recent_only = 0;
    }
}

impl<K: Eq + Hash + Clone, V: Clone> Extend<(K, V)> for Layered<K, V> {
    fn extend<T: IntoIterator<Item = (K, V)>>(&mut self, entries: T) {
        for (key, value) in entries {
            self.insert(key, value);
        }
    }
}

impl<K: Eq + Hash, V> FromIterator<(K, V)> for Layered<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(entries: T) -> Self {
        Self {
            base: Arc::new(entries.into_iter().collect()),
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{Rng, SeedableRng, rngs::StdRng};

    #[test]
    fn holds_what_one_map_would_hold() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut one: HashMap<u16, u32> = (0..500).map(|key| (key, u32::from(key))).collect();
        let mut layered: Layered<u16, u32> = one.iter().map(|(k, v)| (*k, *v)).collect();
        let mut earlier = Vec::new();

        for step in 0..20_000u32 {
            let key = rng.gen_range(0..2_000u16);
            match rng.gen_range(0..100) {
                0 => {
                    earlier.push((layered.clone(), one.clone()));
                    layered.fold();
                }
                1..=40 => {
                    layered.insert(key, step);
                    one.insert(key, step);
                }
                _ => {
                    layered.update_known(&key, &step);
                    if let Some(known) = one.get_mut(&key) {
                        *known = step;
                    }
                }
            }
        }
        earlier.push((layered, one));

        for (layered, one) in earlier {
            assert_eq!(layered.len(), one.len());
            assert_eq!(layered.iter().count(), one.len());
            assert!(
                layered
                    .iter()
                    .all(|(key, value)| one.get(key) == Some(value))
            );
            assert!((0..2_000).all(|key| layered.get(&key) == one.get(&key)));
        }
    }
}
