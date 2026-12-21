// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

pub mod access_mode {
    pub trait AccessMode {
        const READ_ONLY: bool;
    }

    pub struct Read;
    pub struct Write;

    impl AccessMode for Read {
        const READ_ONLY: bool = true;
    }

    impl AccessMode for Write {
        const READ_ONLY: bool = false;
    }
}

/// The trait is used by ChildrenTable.
pub trait WrappedCreateFrom<FromType, ToType> {
    fn take(x: FromType) -> ToType;
    /// Unoptimized default implementation.
    fn take_from(dest: &mut ToType, x: FromType) { *dest = Self::take(x); }
}

impl<'x, T: Clone> WrappedCreateFrom<&'x T, UnsafeCell<T>> for UnsafeCell<T> {
    fn take(val: &'x T) -> UnsafeCell<T> { UnsafeCell::new(val.clone()) }

    fn take_from(dest: &mut UnsafeCell<T>, x: &'x T) {
        dest.get_mut().clone_from(x);
    }
}

use std::cell::UnsafeCell;
