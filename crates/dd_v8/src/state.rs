use futures_util::task::AtomicWaker;
use std::any::{Any, TypeId, type_name};
use std::cell::Cell;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::rc::Rc;
use std::sync::Arc;

#[derive(Default)]
struct TypeIdHasher(u64);

impl TypeIdHasher {
    #[inline]
    fn mix(&mut self, value: u64) {
        self.0 = (self.0 ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 ^= self.0 >> 32;
    }
}

impl Hasher for TypeIdHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &chunk in chunks {
            self.mix(u64::from_ne_bytes(chunk));
        }
        if !rem.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rem.len()].copy_from_slice(rem);
            self.mix(u64::from_ne_bytes(tail));
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix(i);
    }

    #[inline]
    fn write_u128(&mut self, i: u128) {
        self.mix(i as u64);
        self.mix((i >> 64) as u64);
    }
}

#[derive(Clone, Copy, Default)]
struct BuildTypeIdHasher;

impl BuildHasher for BuildTypeIdHasher {
    type Hasher = TypeIdHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        TypeIdHasher(0)
    }
}

/// Per-runtime host state, keyed by type. Ops read and write it; the host
/// fills it before running any script.
pub struct OpState {
    values: HashMap<TypeId, Box<dyn Any>, BuildTypeIdHasher>,
    /// Wakes the runtime's event loop. Anything that makes progress possible
    /// outside an op future (a queue the loop drains, for instance) wakes it.
    pub waker: Arc<AtomicWaker>,
    next_pending_id: Rc<Cell<u32>>,
}

impl Default for OpState {
    fn default() -> Self {
        Self::new(Arc::default())
    }
}

impl OpState {
    pub(crate) fn new(waker: Arc<AtomicWaker>) -> Self {
        Self {
            values: HashMap::with_hasher(BuildTypeIdHasher),
            waker,
            next_pending_id: Rc::new(Cell::new(1)),
        }
    }

    pub(crate) fn shared_pending_id_counter(&self) -> Rc<Cell<u32>> {
        Rc::clone(&self.next_pending_id)
    }

    pub(crate) fn set_next_pending_id(&self, next: u32) {
        self.next_pending_id.set(next.max(1));
    }

    /// Allocates the next unique pending async op ID for this runtime.
    pub fn alloc_pending_id(&self) -> u32 {
        let id = self.next_pending_id.get();
        self.next_pending_id.set(id.wrapping_add(1).max(1));
        id
    }

    pub fn put<T: 'static>(&mut self, value: T) {
        self.values.insert(TypeId::of::<T>(), Box::new(value));
    }

    pub fn has<T: 'static>(&self) -> bool {
        self.values.contains_key(&TypeId::of::<T>())
    }

    pub fn try_borrow<T: 'static>(&self) -> Option<&T> {
        self.values
            .get(&TypeId::of::<T>())
            .and_then(|value| value.downcast_ref())
    }

    pub fn try_borrow_mut<T: 'static>(&mut self) -> Option<&mut T> {
        self.values
            .get_mut(&TypeId::of::<T>())
            .and_then(|value| value.downcast_mut())
    }

    // Named like `RefCell::borrow`, and like it they panic: the host puts
    // every value an op borrows before any op runs, so a missing one is a
    // bug. Values that may be absent go through `try_borrow`.
    #[allow(clippy::should_implement_trait)]
    pub fn borrow<T: 'static>(&self) -> &T {
        self.try_borrow()
            .unwrap_or_else(|| panic!("op state has no {}", type_name::<T>()))
    }

    #[allow(clippy::should_implement_trait)]
    pub fn borrow_mut<T: 'static>(&mut self) -> &mut T {
        self.try_borrow_mut()
            .unwrap_or_else(|| panic!("op state has no {}", type_name::<T>()))
    }

    pub fn try_take<T: 'static>(&mut self) -> Option<T> {
        self.values
            .remove(&TypeId::of::<T>())
            .and_then(|value| value.downcast().ok())
            .map(|value| *value)
    }

    pub fn take<T: 'static>(&mut self) -> T {
        self.try_take()
            .unwrap_or_else(|| panic!("op state has no {}", type_name::<T>()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_keyed_by_type() {
        let mut state = OpState::new(Arc::default());
        state.put(7u32);
        state.put(String::from("seven"));
        *state.borrow_mut::<u32>() += 1;
        assert_eq!(*state.borrow::<u32>(), 8);
        assert_eq!(state.borrow::<String>(), "seven");
        assert!(state.try_borrow::<u64>().is_none());
        assert_eq!(state.take::<u32>(), 8);
        assert!(!state.has::<u32>());
    }
}
