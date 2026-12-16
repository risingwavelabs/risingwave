// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use prost_types::FileDescriptorSet;
use protox::Error;
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

// Resolves imports from a static (import path, source) table — the bundled
// sets Confluent treats as ambient.
struct BundledFileResolver(&'static [(&'static str, &'static str)]);

impl FileResolver for BundledFileResolver {
    fn open_file(&self, name: &str) -> Result<File, Error> {
        let found = self.0.iter().find(|(path, _)| *path == name);
        let (_, content) = found.ok_or_else(|| Error::file_not_found(name))?;
        File::from_source(name, content)
    }
}

fn bundled_resolver() -> ChainFileResolver {
    let mut resolver = ChainFileResolver::new();
    resolver.add(BundledFileResolver(proto_src_google_type::FILES));
    resolver.add(BundledFileResolver(proto_src_confluent::FILES));
    resolver.add(GoogleFileResolver::new());
    resolver
}

/// Whether [`compile_pb`] can resolve this import path without it being passed as a dependency.
pub fn is_bundled_pb(import_path: &str) -> bool {
    bundled_resolver().open_file(import_path).is_ok()
}

// name -> content
pub fn compile_pb(
    main_file: (String, String),
    dependencies: impl IntoIterator<Item = (String, String)>,
) -> Result<FileDescriptorSet, Error> {
    struct MyResolver {
        map: HashMap<String, String>,
    }

    impl MyResolver {
        fn new(
            main_file: (String, String),
            dependencies: impl IntoIterator<Item = (String, String)>,
        ) -> Self {
            let map = std::iter::once(main_file).chain(dependencies).collect();

            Self { map }
        }
    }

    impl FileResolver for MyResolver {
        fn open_file(&self, name: &str) -> Result<File, Error> {
            if let Some(content) = self.map.get(name) {
                Ok(File::from_source(name, content)?)
            } else {
                Err(Error::file_not_found(name))
            }
        }
    }

    let main_file_name = main_file.0.clone();

    // Confluent's Java / Go SDKs prioritize user overrides.
    let mut resolver = ChainFileResolver::new();
    resolver.add(MyResolver::new(main_file, dependencies));
    resolver.add(bundled_resolver());

    let fd = protox::Compiler::with_file_resolver(resolver)
        .include_imports(true)
        .open_file(&main_file_name)?
        .file_descriptor_set();

    Ok(fd)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_bundled_pb() {
        assert!(is_bundled_pb("google/protobuf/wrappers.proto"));
        assert!(is_bundled_pb("google/type/date.proto"));
        assert!(is_bundled_pb("confluent/type/decimal.proto"));
        assert!(!is_bundled_pb("wrappers.proto"));
        assert!(!is_bundled_pb("google/protobuf/unknown.proto"));
    }
}
