pub fn get_bincode_config() -> bincode::config::Configuration<bincode::config::BigEndian> {
    // big-endian matches the openraft examples
    bincode::config::standard()
        .with_big_endian()
        .with_variable_int_encoding()
}

/// converts an id to a byte vector for storing in the database.
/// Note that we're using big endian encoding to ensure correct sorting of keys
pub fn id_to_bin(id: u64) -> Vec<u8> {
    bincode::encode_to_vec(&id, get_bincode_config()).unwrap()
}

pub fn bin_to_id(buf: &[u8]) -> u64 {
    bincode::decode_from_slice(buf, get_bincode_config())
        .map(|(id, _)| id)
        .unwrap()
}
