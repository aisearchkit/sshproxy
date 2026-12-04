use super::*;

#[cfg(test)]
mod build_preferred_tests {
  use super::*;

  #[test]
  fn defaults_to_russh_defaults_when_nothing_is_configured() {
    let preferred = build_preferred(false, &None, &None).unwrap();
    assert_eq!(preferred.cipher, russh::Preferred::DEFAULT.cipher);
    assert_eq!(preferred.kex, russh::Preferred::DEFAULT.kex);
    // Compression off by default means "none" stays first, i.e. never actually
    // negotiated unless the server refuses everything else -- this is what makes
    // `compression: false` a real no-op rather than a config field that lies.
    assert_eq!(preferred.compression.first(), Some(&russh::compression::NONE));
  }

  #[test]
  fn enabling_compression_prefers_zlib_over_none() {
    let preferred = build_preferred(true, &None, &None).unwrap();
    assert_eq!(preferred.compression.first(), Some(&russh::compression::ZLIB));
    assert!(preferred.compression.contains(&russh::compression::NONE));
  }

  #[test]
  fn accepts_a_valid_custom_cipher_list_in_the_given_order() {
    let ciphers = vec![
      "aes256-gcm@openssh.com".to_owned(),
      "chacha20-poly1305@openssh.com".to_owned(),
    ];
    let preferred = build_preferred(false, &Some(ciphers), &None).unwrap();
    assert_eq!(
      preferred.cipher.as_ref(),
      &[russh::cipher::AES_256_GCM, russh::cipher::CHACHA20_POLY1305]
    );
  }

  #[test]
  fn rejects_empty_cipher_and_kex_lists() {
    assert!(build_preferred(false, &Some(Vec::new()), &None).is_err());
    assert!(build_preferred(false, &None, &Some(Vec::new())).is_err());
  }

  #[test]
  fn rejects_an_unknown_cipher_name_instead_of_silently_dropping_it() {
    let err = build_preferred(false, &Some(vec!["not-a-real-cipher".to_owned()]), &None).unwrap_err();
    assert!(
      err.contains("not-a-real-cipher"),
      "error should name the bad value: {err}"
    );
  }

  #[test]
  fn rejects_an_unknown_kex_name() {
    let err = build_preferred(false, &None, &Some(vec!["not-a-real-kex".to_owned()])).unwrap_err();
    assert!(err.contains("not-a-real-kex"), "error should name the bad value: {err}");
  }
}

#[cfg(test)]
mod host_key_pin_tests {
  use super::*;

  #[test]
  fn host_key_pin_ignores_openssh_comments_but_compares_key_material() {
    let key_a = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPX44Jg56bA4tMTLGPQfJZz/dwdVMXtAyhKzb9n5YgLT";
    let key_b = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEEH+gbj9XVeJMzmxNO2P5c74ZdG8Z4M5RthLw/dO8Mc";
    let pinned = PublicKey::from_openssh(&format!("{key_a} provisioned-on-host-a")).unwrap();
    let presented_same = PublicKey::from_openssh(&format!("{key_a} sshd-host-key")).unwrap();
    let presented_different = PublicKey::from_openssh(&format!("{key_b} sshd-host-key")).unwrap();

    assert!(matches_pinned_host_key(&presented_same, &pinned));
    assert!(!matches_pinned_host_key(&presented_different, &pinned));
  }
}
