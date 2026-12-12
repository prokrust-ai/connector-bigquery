use prokrust_connector_sdk::protocol::sha256_hex;
use serde_json::{Value, json};
use std::{fs, path::PathBuf, process::Command};

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn packaged_descriptor_preserves_schemas_and_auth_modes() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let path = std::env::temp_dir().join(format!(
        "prokrust-bigquery-descriptor-{}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();
    let directory = Directory(path);
    let image = format!("sha256:{}", "1".repeat(64));
    let output = Command::new("python3")
        .arg(root.join("scripts/package-descriptor.py"))
        .args(["--release", "1.1.0-rc.2", "--runtime-digest", &image])
        .args(["--controller-digest", &image, "--output"])
        .arg(&directory.0)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let load = |name: &str, expected: &str| -> Value {
        let bytes = fs::read(directory.0.join(name)).unwrap();
        assert_eq!(format!("sha256:{}", sha256_hex(&bytes)), expected);
        serde_json::from_slice(&bytes).unwrap()
    };
    let descriptor = load(
        "descriptor.json",
        std::str::from_utf8(&output.stdout).unwrap().trim(),
    );
    assert_eq!(descriptor["providerId"], "prokrust.ai/bigquery");
    assert_eq!(descriptor["release"], "1.1.0-rc.2");
    let connection = &descriptor["connectionKinds"][0];
    assert_eq!(
        connection["apiVersion"],
        "google.sources.prokrust.ai/v1beta1"
    );
    assert_eq!(connection["kind"], "BigQueryConnection");
    let load_schema = |schema: &Value| {
        load(
            schema["file"].as_str().unwrap(),
            schema["sha256"].as_str().unwrap(),
        )
    };
    let schema = load_schema(&connection["schema"]);
    let selector = load_schema(&descriptor["selectorSchemas"][0]);
    jsonschema::validator_for(&selector).unwrap();
    let kind = jsonschema::validator_for(&schema).unwrap();
    for mode in [
        None,
        Some("serviceAccountKey"),
        Some("impersonation"),
        Some("federation"),
        Some("unknown"),
    ] {
        for key in [false, true] {
            for audience in [false, true] {
                let mut value = json!({
                    "project": "bigquery-public-data", "billingProject": "example-billing",
                    "location": "us", "datasets": ["thelook_ecommerce"],
                    "expectedServiceAccountEmail": "reader@source-project.iam.gserviceaccount.com"
                });
                if let Some(mode) = mode {
                    value["authMode"] = json!(mode);
                }
                if key {
                    value["credentialsSecretRef"] = json!({"name": "source-credentials"});
                }
                if audience {
                    value["federationAudience"] = json!(
                        "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/example-pool/providers/sample-provider"
                    );
                }
                let accepted = match mode {
                    None | Some("serviceAccountKey") => key && !audience,
                    Some("impersonation") => !key && !audience,
                    Some("federation") => !key && audience,
                    _ => false,
                };
                assert_eq!(
                    kind.is_valid(&value),
                    accepted,
                    "mode={mode:?}, key={key}, audience={audience}"
                );
            }
        }
    }
}
