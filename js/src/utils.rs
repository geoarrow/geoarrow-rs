use arrow_buffer::OffsetBuffer;
#[cfg(feature = "console_error_panic_hook")]
use wasm_bindgen::prelude::*;

#[cfg(feature = "console_error_panic_hook")]
#[wasm_bindgen]
pub fn set_panic_hook() {
    // When the `console_error_panic_hook` feature is enabled, we can call the
    // `set_panic_hook` function at least once during initialization, and then
    // we will get better error messages if our code ever panics.
    //
    // For more details see
    // https://github.com/rustwasm/console_error_panic_hook#readme
    console_error_panic_hook::set_once();
}

/// Convert vec to OffsetsBuffer
///
/// # Panics
///
/// Panics if `v` is empty, contains negative values, or is not monotonically non-decreasing.
pub fn vec_to_offsets(v: Vec<i32>) -> OffsetBuffer<i32> {
    OffsetBuffer::new(v.into())
}

// A macro to provide `println!(..)`-style syntax for `console.log` logging.
#[cfg(target_arch = "wasm32")]
#[macro_export]
macro_rules! log {
    ( $( $t:tt )* ) => {
        web_sys::console::log_1(&format!( $( $t )* ).into());
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[macro_export]
macro_rules! log {
    ( $( $t:tt )* ) => {
        println!("LOG - {}", format!( $( $t )* ));
    }
}

#[cfg(test)]
mod tests {
    use super::vec_to_offsets;

    #[test]
    fn vec_to_offsets_accepts_valid_offsets() {
        let offsets = vec_to_offsets(vec![0, 2, 2, 5]);
        assert_eq!(offsets.as_ref(), &[0, 2, 2, 5]);
    }

    #[test]
    #[should_panic]
    fn vec_to_offsets_rejects_negative_offset() {
        let _ = vec_to_offsets(vec![-5, 0]);
    }

    #[test]
    #[should_panic]
    fn vec_to_offsets_rejects_decreasing_offsets() {
        let _ = vec_to_offsets(vec![0, 5, 2]);
    }

    #[test]
    #[should_panic]
    fn vec_to_offsets_rejects_empty_vec() {
        let _ = vec_to_offsets(vec![]);
    }
}
