/// The package version the [kChecksums] belong to.
const kChecksumsVersion = '0.1.0';

/// The sha256 of each prebuilt library of the Release `v$kChecksumsVersion`, by target triple.
const kChecksums = <String, String>{
  'aarch64-apple-darwin': '8a91d483e4dd51d7d655c07f35bb4c71b025150465b957e35d8889024d2156de',
  'x86_64-apple-darwin': '978c43b88ab076ce243dbbe3fbf33b56587a905a109c86ee94f46ddf44dcc695',
  'x86_64-unknown-linux-gnu': 'd319d5eba085d48b6c8e4304cd73616888e5839b12ae4ab7135260f1ae66af48',
  'aarch64-unknown-linux-gnu': '880ee7397f97d2e795c5cb1a6a7b4f774f99f6f8c855f8ccff3d405303f01b9c',
  'x86_64-pc-windows-msvc': 'c83df997b0214e2f1d2287300733d28c5e2192d452cb5de774378ad3dbe20096',
};
