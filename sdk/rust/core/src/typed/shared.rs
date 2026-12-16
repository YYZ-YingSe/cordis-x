use super::Walk;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// Backing storage for a generated shared list. Cloning a containing DTO only
/// retains the vector. Prost still sees its normal collection during decoding,
/// and a mutable borrow first detaches any other snapshot of this list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shared<T>(Arc<T>);

impl<T> From<T> for Shared<T> {
    fn from(value: T) -> Self {
        Self(Arc::new(value))
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> DerefMut for Shared<T> {
    fn deref_mut(&mut self) -> &mut T {
        Arc::make_mut(&mut self.0)
    }
}

impl<T: Clone> Shared<T> {
    /// Recover the collection, moving it out when this is the last owner.
    pub fn into_inner(self) -> T {
        Arc::unwrap_or_clone(self.0)
    }
}

impl<T: Walk> Walk for Shared<T> {
    fn walk(&self, depth: usize) -> Result<(), String> {
        self.0.walk(depth)
    }
}

impl<'a, T> IntoIterator for &'a Shared<Vec<T>> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T: Clone> IntoIterator for &'a mut Shared<Vec<T>> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

impl<T: Clone> IntoIterator for Shared<Vec<T>> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;
    fn into_iter(self) -> Self::IntoIter {
        self.into_inner().into_iter()
    }
}

impl<T> FromIterator<T> for Shared<Vec<T>> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Vec::from_iter(iter).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    struct List {
        #[prost(message, repeated, tag = "1")]
        items: Shared<Vec<Item>>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Item {
        #[prost(string, tag = "1")]
        name: String,
    }

    #[test]
    fn snapshots_detach_for_both_edits_and_prost_merge() {
        use prost::Message;
        let initial = List {
            items: vec![Item { name: "old".into() }].into(),
        };
        let mut edited = initial.clone();
        assert_eq!(initial.items.as_ptr(), edited.items.as_ptr());
        edited.items[0].name.push('!');
        assert_eq!(initial.items[0].name, "old");
        let mut merged = initial.clone();
        merged.merge(edited.encode_to_vec().as_slice()).unwrap();
        assert_eq!(merged.items.len(), 2);
        assert_eq!(merged.items[1].name, "old!");
        assert_eq!(initial.items.len(), 1);
        assert_eq!(
            List::decode(initial.encode_to_vec().as_slice()).unwrap(),
            initial
        );
    }
}
