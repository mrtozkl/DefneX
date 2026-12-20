use super::*;
use serde_json::json;

fn request() -> Request {
    Request {
        database_id: "fixture".into(),
        schema: "public".into(),
        table: "orders".into(),
        rows: 6,
        seed: 42,
        llm: None,
        model: None,
        output_schema: None,
        summary_only: false,
        sample_rows: default_sample(),
        rules: vec![],
        sensitive: vec![],
    }
}

fn name(table: &str) -> Name {
    Name {
        schema: "public".into(),
        table: table.into(),
    }
}

fn table(table: &str, columns: &[&str], sample: Vec<Vec<Value>>) -> Table {
    Table {
        def: Definition {
            name: name(table),
            columns: columns
                .iter()
                .map(|c| Column {
                    name: c.to_string(),
                    data_type: "integer".into(),
                    nullable: true,
                    kind: "int4".into(),
                    width: None,
                    scale: 0,
                })
                .collect(),
            primary_key: vec![columns[0].into()],
            unique: vec![],
            foreign_keys: vec![],
            virtual_columns: Default::default(),
            checks: vec![],
        },
        statistics: columns
            .iter()
            .map(|c| (c.to_string(), json!({"min":1,"max":10,"distinct":2})))
            .collect(),
        source_rows: sample.len() as i64,
        sample,
        words: BTreeMap::new(),
        generated_rows: 0,
        quality: Value::Null,
        protected: Default::default(),
        rows: Vec::new(),
    }
}

fn populate(tables: &mut [Table], n: usize, seed: u32) -> Result<()> {
    use rand::SeedableRng;
    generate::populate(
        tables,
        n,
        seed,
        &mut rand::rngs::StdRng::seed_from_u64(seed.into()),
        &mut Default::default(),
    )
}

#[test]
fn profile_handles_pairwise_nulls_and_repeated_categories() {
    let mut t = table(
        "items",
        &["id", "price", "discount", "brand"],
        (0..10)
            .map(|i| {
                vec![
                    json!(i),
                    json!(i as f64 * 1.5),
                    if i == 1 { Value::Null } else { json!(20 - i) },
                    json!([5, 900 + i % 3]),
                ]
            })
            .collect(),
    );
    t.def.columns[3].kind = "text".into();
    profile::analyze(&mut t);
    let pair = &t.statistics["price"]["strongest_correlation"];
    assert_eq!(pair["column"], "discount");
    assert_eq!(pair["pairs"], 9);
    assert!((pair["pearson"].as_f64().unwrap() + 1.).abs() < 1e-10);
    assert_eq!(t.statistics["brand"]["sample_top_counts"], json!([4, 3, 3]));
    assert_eq!(t.sample[0][3][1], t.sample[3][3][1]);
}

#[test]
fn composite_shared_and_nullable_keys_remain_linked() {
    let mut orders = table(
        "orders",
        &["id", "shop", "buyer"],
        vec![
            vec![json!(5), json!(4), json!(7), json!(51)],
            vec![json!(6), json!(4), json!(7), json!(51)],
            vec![json!(7), Value::Null, Value::Null, Value::Null],
        ],
    );
    orders.def.foreign_keys.push(ForeignKey {
        match_full: true,
        columns: vec!["shop".into(), "buyer".into()],
        parent: name("customers"),
        references: vec!["region".into(), "id".into()],
    });
    let mut customers = table(
        "customers",
        &["id", "region"],
        vec![vec![json!(7), json!(4), json!(21)]],
    );
    customers.def.primary_key.push("region".into());
    customers.def.foreign_keys.push(ForeignKey {
        match_full: false,
        columns: vec!["region".into()],
        parent: name("shops"),
        references: vec!["id".into()],
    });
    let shops = table("shops", &["id"], vec![vec![json!(4)]]);
    let mut data = vec![orders, customers, shops];
    populate(&mut data, 6, 42).unwrap();
    assert_eq!(data[0].rows.len(), 6);
    assert_eq!(data[1].rows.len(), 2);
    assert_eq!(data[0].rows[0]["buyer"], data[0].rows[1]["buyer"]);
    assert!(data[0].rows[2]["buyer"].is_null());
    for row in &data[0].rows {
        assert!(
            row["shop"].is_null()
                || data[1]
                    .rows
                    .iter()
                    .any(|p| row["shop"] == p["region"] && row["buyer"] == p["id"])
        );
    }
    for row in &data[1].rows {
        assert!(data[2].rows.iter().any(|p| row["region"] == p["id"]));
    }
}

#[test]
fn cycles_are_bounded_and_missing_parents_fail() {
    let mut a = table(
        "staff",
        &["id", "manager"],
        vec![vec![json!(8), json!(9), json!(27)]],
    );
    a.def.foreign_keys.push(ForeignKey {
        match_full: false,
        columns: vec!["manager".into()],
        parent: name("staff"),
        references: vec!["id".into()],
    });
    populate(std::slice::from_mut(&mut a), 20, 1).unwrap();
    assert!(a
        .rows
        .iter()
        .all(|r| a.rows.iter().any(|p| p["id"] == r["manager"])));
    a.rows.clear();
    a.def.foreign_keys[0].parent = name("missing");
    assert!(populate(&mut [a], 1, 42).is_err());
}

#[tokio::test]
async fn external_services_receive_only_text_metadata_and_cannot_override_keys() {
    for protocol in [Protocol::Ollama, Protocol::Vllm, Protocol::OpenAi] {
        check_service(protocol).await;
    }
}

async fn check_service(protocol: Protocol) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut length = 0;
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            headers.push_str(&line);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        let labels = r#"{"f0":["Luna","Riva"],"id":["999"]}"#;
        let response = match protocol {
            Protocol::Ollama => json!({"response":labels}),
            _ => json!({"choices":[{"message":{"content":labels}}]}),
        }
        .to_string();
        let http = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{response}",
            response.len()
        );
        reader.get_mut().write_all(http.as_bytes()).await.unwrap();
        (headers, String::from_utf8(body).unwrap())
    });
    let mut t = table(
        "items",
        &["id", "brand"],
        vec![vec![json!(8734567), json!([4, 1234567])]],
    );
    t.def.columns[1].kind = "text".into();
    t.def.columns[1].data_type = "text".into();
    let mut tables = [t];
    let service = Provider {
        protocol,
        base_url: url,
        model: Some("served-model".into()),
        api_key_env: None,
        api_key: Some("test-token".into()),
    };
    service.suggest(None, &mut tables).await.unwrap();
    let (headers, body) = server.await.unwrap();
    assert!(headers
        .to_lowercase()
        .contains("authorization: bearer test-token"));
    let payload: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["model"], "served-model");
    if protocol == Protocol::Ollama {
        assert!(headers.starts_with("POST /api/generate "));
        assert!(payload["prompt"].is_string());
    } else {
        assert!(headers.starts_with("POST /v1/chat/completions "));
        assert_eq!(payload["messages"][0]["role"], "user");
    }
    assert!(body.contains("brand") && body.contains("length_stats"));
    assert!(!body.contains("8734567") && !body.contains("1234567"));
    populate(&mut tables, 1, 42).unwrap();
    assert_eq!(tables[0].rows[0]["id"], 1);
    assert!(matches!(
        tables[0].rows[0]["brand"].as_str(),
        Some("Luna" | "Riva")
    ));
}

#[tokio::test]
async fn invalid_requests_fail_before_connecting() {
    let db = DatabaseDefinition::default();
    for (engine, target) in [
        (EngineKind::Postgres, "public"),
        (EngineKind::Postgres, "pg_reserved"),
        (EngineKind::Oracle, "public"),
        (EngineKind::Oracle, "SYS"),
        (EngineKind::Oracle, "system"),
    ] {
        let config = DatabaseDefinition {
            engine,
            ..Default::default()
        };
        let req = Request {
            output_schema: Some(target.into()),
            ..request()
        };
        assert!(run(&config, req, None)
            .await
            .unwrap_err()
            .message
            .contains("separate"));
    }
    let mut req = request();
    req.rows = 0;
    assert!(run(&db, req, None)
        .await
        .unwrap_err()
        .message
        .contains("rows"));
    assert!(serde_json::from_value::<Request>(json!({"database_id":"db","schema":"s","table":"t","rows":1,"seed":42,"endpoint":"external"})).is_err());
}

#[tokio::test]
#[ignore = "requires an empty disposable PostgreSQL database in DEFNEX_SYNTHETIC_TEST_PG"]
async fn live_postgres_synthetic() {
    let db = DatabaseDefinition {
        connection_string: Some(std::env::var("DEFNEX_SYNTHETIC_TEST_PG").unwrap()),
        ..Default::default()
    };
    let client = crate::catalog::postgres_client(&db).await.unwrap();
    client.batch_execute(r#"
        CREATE SCHEMA crm;
        CREATE TABLE crm.customers (region int, id int, full_name varchar(32), email text UNIQUE, PRIMARY KEY(region,id));
        CREATE TABLE public.orders (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, region int, buyer int, amount numeric(9,2),
            ordered date, updated timestamptz, active boolean, code uuid, "odd""name" text,
            FOREIGN KEY(region,buyer) REFERENCES crm.customers(region,id) MATCH FULL);
        INSERT INTO crm.customers VALUES(5,31,'Private Name','private@real.local'),(6,31,'Second Name','second@real.local');
        INSERT INTO public.orders(region,buyer,amount,ordered,updated,active,code,"odd""name")
        SELECT CASE WHEN i=3 THEN NULL ELSE 5+(i%2) END,CASE WHEN i=3 THEN NULL ELSE 31 END,
            i*1.5,'2026-01-01'::date+i,now(),i%2=1,'00000000-0000-0000-0000-000000000001','Secret'
            FROM generate_series(1,12) i;
    "#).await.unwrap();
    let mut req = request();
    req.rows = 24;
    let preview = run(&db, req, None).await.unwrap();
    let json = serde_json::to_string(&preview).unwrap();
    for private in ["Private Name", "real.local", "Secret", "0000-000000000001"] {
        assert!(!json.contains(private));
    }
    assert_eq!(preview.tables[0].statistics["amount"]["mean"], 9.75);
    assert_eq!(preview.tables[0].statistics["buyer"]["nulls"], 1);
    let mut req = request();
    req.rows = 24;
    req.output_schema = Some("sandbox".into());
    req.summary_only = true;
    let saved = run(&db, req, None).await.unwrap();
    assert!(saved.files.is_empty());
    assert_eq!(saved.tables[0].generated_rows, 24);
    assert_eq!(preview.tables[0].rows, saved.tables[0].rows);
    let counts=client.query_one("SELECT (SELECT count(*) FROM public.orders),(SELECT count(*) FROM sandbox.orders),
        (SELECT count(*) FROM sandbox.orders o JOIN sandbox.customers c ON o.buyer=c.id AND o.region=c.region),
        (SELECT count(*) FROM pg_constraint WHERE conrelid='sandbox.orders'::regclass AND confrelid='sandbox.customers'::regclass AND confmatchtype='f' AND convalidated)",&[]).await.unwrap();
    for (i, n) in [12, 24, 22, 1].into_iter().enumerate() {
        assert_eq!(counts.get::<_, i64>(i), n);
    }
    // Cross both former limits, and validate the streamed export and committed foreign keys.
    use tokio::io::AsyncReadExt;
    let mut req = request();
    req.rows = 50_001;
    req.output_schema = Some("large_run".into());
    let result = run(&db, req, None).await.unwrap();
    assert_eq!(result.tables[0].rows.len(), 5);
    assert_eq!(result.tables[0].generated_rows, 50_001);
    let mut bytes = Vec::new();
    result
        .into_json()
        .unwrap()
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    let full: Value = serde_json::from_slice(&bytes).unwrap();
    let rows = full["tables"][0]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 50_001);
    assert_eq!(rows[50_000]["id"], 50_001);
    let check=client.query_one(
        "SELECT count(*),count(*) FILTER (WHERE o.buyer IS NOT NULL AND c.id IS NULL)
         FROM large_run.orders o LEFT JOIN large_run.customers c ON o.region=c.region AND o.buyer=c.id",
         &[]).await.unwrap();
    assert_eq!(check.get::<_, i64>(0), 50_001);
    assert_eq!(check.get::<_, i64>(1), 0);
    client
        .batch_execute("ALTER TABLE public.orders ADD CHECK (id <= 2048)")
        .await
        .unwrap();
    let mut req = request();
    req.output_schema = Some("rejected".into());
    req.rows = 2049;
    req.summary_only = true;
    assert!(run(&db, req, None)
        .await
        .unwrap_err()
        .message
        .contains("23514"));
    let rolled_back: bool = client
        .query_one("SELECT to_regnamespace('rejected') IS NULL", &[])
        .await
        .unwrap()
        .get(0);
    assert!(rolled_back);
}

#[tokio::test]
#[ignore = "requires disposable Oracle schemas and DEFNEX_SYNTHETIC_ORACLE_PASSWORD"]
async fn live_oracle_synthetic() {
    let owner = std::env::var("DEFNEX_SYNTHETIC_ORACLE_OWNER").unwrap_or_else(|_| "SYN_DST".into());
    let db = DatabaseDefinition {
        engine: EngineKind::Oracle,
        host: Some("127.0.0.1".into()),
        port: Some(
            std::env::var("DEFNEX_SYNTHETIC_ORACLE_PORT")
                .unwrap()
                .parse()
                .unwrap(),
        ),
        service_name: Some("FREEPDB1".into()),
        username: Some(owner.clone()),
        password: Some(std::env::var("DEFNEX_SYNTHETIC_ORACLE_PASSWORD").unwrap()),
        ..Default::default()
    };
    let make = || Request {
        schema: "SYN_SRC".into(),
        table: "ORDERS".into(),
        rows: 10001,
        ..request()
    };
    let owners = crate::catalog::browse(&db, None, None).await.unwrap();
    assert!(owners.iter().any(|e| e.name == "SYN_SRC"));
    let tables = crate::catalog::browse(&db, Some("SYN_SRC"), None)
        .await
        .unwrap();
    assert!(tables.iter().any(|e| e.name == "ORDERS"));
    let preview = run(&db, make(), None).await.unwrap();
    assert_eq!(preview.tables[0].source_rows, 300);
    assert_eq!(preview.tables[0].statistics["BUYER"]["nulls"], 30);
    assert_eq!(preview.tables[0].statistics["AMOUNT"]["mean"], 225.75);
    assert_eq!(
        preview.tables[0].def.foreign_keys[0].references,
        ["REGION", "ID"]
    );
    assert_eq!(preview.tables[0].generated_rows, 10001);
    assert!(preview.tables[0].rows[0]["ORDERED"]
        .as_str()
        .unwrap()
        .contains('T'));
    let mut req = make();
    req.output_schema = Some(owner.clone());
    req.summary_only = true;
    let saved = run(&db, req, None).await.unwrap();
    assert_eq!(saved.tables[0].rows, preview.tables[0].rows);
    let large = run(
        &db,
        Request {
            schema: owner.clone(),
            seed: 43,
            rows: 10,
            ..make()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(large.tables[0].source_rows, 10001);
    let again = Request {
        output_schema: Some(owner.clone()),
        ..make()
    };
    assert!(run(&db, again, None)
        .await
        .unwrap_err()
        .message
        .contains("already exists"));
    // Overflow NUMBER(4) after several successful batches. Oracle DDL remains.
    let docs = Request {
        table: "DOCUMENTS".into(),
        rows: 12,
        output_schema: Some(owner.clone()),
        ..make()
    };
    run(&db, docs, None).await.unwrap();
    let wide = Request {
        table: "WIDE_SAMPLE".into(),
        rows: 270,
        output_schema: Some(owner.clone()),
        ..make()
    };
    run(&db, wide, None).await.unwrap();
    let overflow = Request {
        output_schema: Some(owner),
        table: "LIMITED".into(),
        summary_only: true,
        ..make()
    };
    let error = run(&db, overflow, None).await.unwrap_err();
    assert!(
        error.message.contains("insert") || error.message.contains("rejected"),
        "{}",
        error.message
    );
    let conn = crate::catalog::oracle_client(&db).await.unwrap();
    let wide=crate::oracle::source::query_all(&conn,
        "SELECT TO_CHAR(COUNT(*)) FROM wide_sample WHERE LENGTH(text_1)=256 AND LENGTH(text_36)=256",&[]).await.unwrap();
    assert_eq!(wide.rows[0].get_string(0), Some("270"));
    let doc=crate::oracle::source::query_all(&conn,
        "SELECT TO_CHAR(COUNT(*)) FROM documents WHERE doubled=2*amount AND DBMS_LOB.GETLENGTH(body)=256 AND DBMS_LOB.GETLENGTH(attachment)=3 AND DBMS_LOB.GETLENGTH(title)=3",&[]).await.unwrap();
    assert_eq!(doc.rows[0].get_string(0), Some("4"));
    let empty=crate::oracle::source::query_all(&conn,"SELECT TO_CHAR(COUNT(*)) FROM documents WHERE DBMS_LOB.GETLENGTH(body)=0 AND DBMS_LOB.GETLENGTH(attachment)=0",&[]).await.unwrap();
    assert_eq!(empty.rows[0].get_string(0), Some("4"));
    assert!(conn
        .execute("INSERT INTO documents(id,amount) VALUES(999,-1)", &[])
        .await
        .is_err());
    let conn = crate::catalog::oracle_client(&db).await.unwrap();
    let counts = crate::oracle::source::query_all(
        &conn,
        "SELECT TO_CHAR((SELECT COUNT(*) FROM limited)),
                TO_CHAR((SELECT COUNT(*) FROM user_tables WHERE table_name LIKE 'DX_STG_%')),
                TO_CHAR((SELECT COUNT(*) FROM syn_src.orders)) FROM dual",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(counts.rows[0].get_string(0), Some("0"));
    assert_eq!(counts.rows[0].get_string(1), Some("0"));
    assert_eq!(counts.rows[0].get_string(2), Some("300"));
    let result=crate::oracle::source::query_all(&conn,
        "SELECT TO_CHAR(COUNT(*)),TO_CHAR(COUNT(DISTINCT o.id)),TO_CHAR(COUNT(CASE WHEN o.buyer IS NOT NULL AND c.id IS NULL THEN 1 END)), TO_CHAR(MAX(LENGTH(o.note)))
         FROM orders o LEFT JOIN customers c ON o.region=c.region AND o.buyer=c.id",&[]).await.unwrap();
    let r = &result.rows[0];
    assert_eq!(r.get_string(0), Some("10001"));
    assert_eq!(r.get_string(1), Some("10001"));
    assert_eq!(r.get_string(2), Some("0"));
    assert_eq!(r.get_string(3), Some("256"));
}

#[test]
fn protection_spreads_across_related_keys_and_redacts_the_report() {
    let mut child = table(
        "orders",
        &["id", "buyer", "comment"],
        vec![vec![json!(1), json!(7), json!([9, 123]), json!(77)]],
    );
    child.def.columns[2].kind = "text".into();
    child.statistics.get_mut("comment").unwrap()["pii"] = json!(true);
    child.def.foreign_keys.push(ForeignKey {
        parent: name("contacts"),
        columns: vec!["buyer".into()],
        references: vec!["tckn".into()],
        match_full: false,
    });
    let parent = table("contacts", &["tckn"], vec![vec![json!(7)]]);
    let mut tables = vec![child, parent];
    protection::configure(&mut tables, &request()).unwrap();
    populate(&mut tables, 2, 42).unwrap();
    assert_eq!(tables[0].rows[0]["buyer"], tables[1].rows[0]["tckn"]);
    assert!(tables[0].rows[0]["buyer"].as_u64().unwrap() > 10);
    assert!(tables[0].rows[0]["comment"]
        .as_str()
        .unwrap()
        .starts_with("sx"));
    quality::Report::default().finish(&mut tables[0]);
    assert_eq!(tables[0].statistics["buyer"], json!({"protected":true}));
    assert_eq!(tables[0].statistics["comment"], json!({"protected":true}));
    tables[0].statistics.get_mut("comment").unwrap()["reserved"] = json!(true);
    let mut req = request();
    req.sensitive.push("comment".into());
    assert!(protection::configure(&mut tables, &req).is_err());
}

#[test]
fn numeric_and_date_rules_are_enforced_and_conflicts_rejected() {
    let mut t = table("orders", &["id", "amount", "ordered", "delivered"], vec![]);
    t.def.columns[2].kind = "date".into();
    t.def.columns[3].kind = "date".into();
    t.rows.push(
        serde_json::from_value(
            json!({"id":1,"amount":-1,"ordered":"2026-02-01","delivered":"2026-01-20"}),
        )
        .unwrap(),
    );
    let rules = rules::parse(&t, &["ordered < delivered".into(), "amount >= 2.5".into()]).unwrap();
    rules::apply(&mut t, &rules).unwrap();
    assert_eq!(t.rows[0]["ordered"], "2026-01-19");
    assert_eq!(t.rows[0]["amount"], 3);
    let impossible = rules::parse(&t, &["amount > 2".into(), "amount < 3".into()]).unwrap();
    assert!(rules::apply(&mut t, &impossible).is_err());
    for invalid in [
        "id > 1",
        "ordered < amount",
        "amount > 1; DROP",
        "amount > unknown",
    ] {
        assert!(rules::parse(&t, &[invalid.into()]).is_err());
    }
}

#[test]
fn quality_compares_all_batches_and_detects_drift() {
    let mut t = table(
        "orders",
        &["id", "amount"],
        (0..10).map(|n| vec![json!(n), json!(n)]).collect(),
    );
    t.statistics.insert(
        "amount".into(),
        json!({"mean":4.5,"nulls":0,"min":0,"max":9,"quartiles":[2.25,4.5,6.75]}),
    );
    let mut baseline = quality::Report::default();
    for start in [0, 5] {
        t.rows = (start..start + 5)
            .map(|n| BTreeMap::from([("amount".into(), json!(n))]))
            .collect();
        baseline.record(&t);
        t.generated_rows += t.rows.len();
    }
    baseline.finish(&mut t);
    assert_eq!(t.quality["score"], 100.);
    assert_eq!(t.quality["columns"]["amount"]["mean"], 4.5);
    t.rows = vec![BTreeMap::from([("amount".into(), json!(100))]); 10];
    let mut drift = quality::Report::default();
    drift.record(&t);
    drift.finish(&mut t);
    assert!(t.quality["score"].as_f64().unwrap() < 60.);
}

#[test]
fn joint_rank_order_is_recovered_without_moving_nulls() {
    let mut t = table(
        "m",
        &["id", "x", "y"],
        (0..40)
            .map(|i| {
                vec![
                    json!(i),
                    json!(i),
                    if i == 20 { Value::Null } else { json!(39 - i) },
                ]
            })
            .collect(),
    );
    for k in ["x", "y"] {
        t.statistics.insert(
            k.into(),
            json!({"min":0,"max":39,"distinct":40,"stddev":15}),
        );
    }
    populate(std::slice::from_mut(&mut t), 40, 24).unwrap();
    assert!(t.rows[20]["y"].is_null());
    let rows = t
        .rows
        .iter()
        .filter(|v| !v["y"].is_null())
        .collect::<Vec<_>>();
    assert!(rows
        .windows(2)
        .all(|w| w[0]["x"].as_i64() <= w[1]["x"].as_i64()
            && w[0]["y"].as_i64() >= w[1]["y"].as_i64()));
}

#[tokio::test]
async fn progress_stops_before_commit_and_rejects_late_cancellation() {
    let p = Progress::background();
    assert!(p.command("pause"));
    let copy = p.clone();
    let task = tokio::spawn(async move { copy.checkpoint("generating", 2048).await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert!(p.command("resume"));
    task.await.unwrap().unwrap();
    assert_eq!(p.status().completed, 2048);
    assert!(p.command("cancel"));
    assert!(p.checkpoint("committing", 4096).await.is_err());
    let p = Progress::default();
    p.checkpoint("committing", 10).await.unwrap();
    assert!(!p.command("cancel"));
}

#[tokio::test]
#[ignore = "requires an already running vLLM service"]
async fn live_vllm_synthetic() {
    let provider = Provider {
        protocol: Protocol::Vllm,
        base_url: std::env::var("DEFNEX_SYNTHETIC_VLLM_URL").unwrap(),
        model: Some(std::env::var("DEFNEX_SYNTHETIC_VLLM_MODEL").unwrap()),
        api_key_env: None,
        api_key: std::env::var("DEFNEX_SYNTHETIC_VLLM_TOKEN").ok(),
    };
    provider.test().await.unwrap();
    let mut items = table(
        "items",
        &["id", "brand"],
        vec![vec![json!(1), json!([5, 1])]],
    );
    items.def.columns[1].kind = "text".into();
    items.def.columns[1].data_type = "text".into();
    let mut tables = [items];
    provider.suggest(None, &mut tables).await.unwrap();
    populate(&mut tables, 3, 42).unwrap();
    assert!(tables[0].words["brand"]
        .contains(&tables[0].rows[0]["brand"].as_str().unwrap().to_string()));
}
