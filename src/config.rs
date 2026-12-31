use serde::Deserialize;
use std::collections::HashMap;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct DatabaseConfig {
    pub databases: HashMap<String, String>,
}

pub struct Config {
    pub databases: HashMap<String, String>,
}

impl Config {
    pub fn load(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let content = fs::read_to_string(path)?;
        let cfg: DatabaseConfig = serde_json::from_str(&content)?;
        Ok(Self {
            databases: cfg.databases,
        })
    }
}
