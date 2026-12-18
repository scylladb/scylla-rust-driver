pub(crate) mod safe_format;

pub mod parse;

// This is a hack to enable setting the proper Rust type name in error messages,
// even though the error originates from some helper type used underneath.
// ASSUMPTION: This should be used:
// - ONLY in proper type_check()/deserialize()/serialize() implementation,
// - BEFORE an error is cloned (because otherwise the Arc::get_mut fails).
macro_rules! make_error_replace_rust_name {
    ($(#[$attr:meta])* $privacy: vis, $fn_name: ident, $outer_err: ty, $inner_err: ident) => {
        $(#[$attr])*
        $privacy fn $fn_name<RustT: ?Sized>(mut err: $outer_err) -> $outer_err {
            let rust_name = std::any::type_name::<RustT>();
            if let Some(inner) = err.try_downcast_mut::<$inner_err>() {
                inner.rust_name = rust_name;
            } else if let Some(inner) = err.downcast_ref::<$inner_err>() {
                if inner.rust_name != rust_name {
                    return <$outer_err>::new($inner_err {
                        rust_name,
                        ..inner.clone()
                    });
                }
            }

            err
        }
    };
}
pub(crate) use make_error_replace_rust_name;
