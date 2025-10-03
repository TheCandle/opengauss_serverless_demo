use axum::{
    Router,
    extract::{Path, Query},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json,
};
use axum::body::Body;
use libc::{EINTR, EIO, pread};
use serde::Deserialize;
use serde::Serialize;
use tklog::{info, warn};
use std::io::Error;
use std::os::unix::io::AsRawFd;
use std::{fs::File, net::SocketAddr, path::PathBuf};
use tokio::fs; // 使用 Tokio 的异步文件操作
use tokio::task::spawn_blocking;
use std::process::Command;
use std::process::Stdio;
use opengauss::{Client, NoTls};

const STORAGE_DIR: &str = "/home/candle/GaussData";
const EIO_RETRY_TIMES: usize = 3;

// 数据库连接常量
const DB_NAME: &str = "tpch_cs";
const DB_PORT: u16 = 5434;
const DB_USER: &str = "candle";

#[derive(Deserialize)]
struct CUInfo {
    rel: String,
    col: i32,
}

// 请求参数结构体
#[derive(Deserialize)]
struct ReadParams {
    offset: usize,
    length: usize,
}

// plan请求参数结构体
#[derive(Deserialize)]
struct PlanRequest {
    plan: String,
}

// 定义返回的 JSON 结构
#[derive(Serialize, Deserialize)]
struct SuccessResponse {
    status: String,
    count: usize,
    data: Vec<i32>,
}

// pread 安全读取
fn file_pread(file: &File, buf: &mut [u8], offset: usize) -> Result<usize, Error> {
    let fd = file.as_raw_fd();
    let mut retry_count = 0;

    loop {
        let ret = unsafe {
            pread(
                fd,
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };

        if ret >= 0 {
            return Ok(ret as usize);
        }

        let err = Error::last_os_error();
        let errno = err.raw_os_error().unwrap_or(0);

        match errno {
            EINTR => continue,
            EIO if retry_count < EIO_RETRY_TIMES => {
                retry_count += 1;
                eprintln!("EIO error, retry {}/{}", retry_count, EIO_RETRY_TIMES);
                continue;
            }
            _ => return Err(err),
        }
    }
}

// 路由处理器
async fn get_file(Path(filename): Path<String>, Query(params): Query<ReadParams>) -> Response {
    info!(
        format!("Received request for file: {}, offset: {}, length: {}",
        filename, params.offset, params.length)
    );
    let mut path = PathBuf::from(STORAGE_DIR);
    path.push(&filename);
    
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) => {
            return (StatusCode::NOT_FOUND, format!("File open error: {}", e)).into_response();
        }
    };

    let mut buf = vec![0u8; params.length];
    match file_pread(&file, &mut buf, params.offset) {
        Ok(n) => {
            buf.truncate(n);
            (
                StatusCode::OK,
                [("Content-Type", "application/octet-stream")],
                buf,
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("pread error: {}", e),
        )
            .into_response(),
    }
}

// 根据查询计划执行
async fn exec_plan(Query(params): Query<PlanRequest>) -> Response {
    info!(
        format!("Received request for plan: {}", params.plan)
    );
    // 定义要写入的文件路径
    let file_path = "tmp_received_plan.sql";

    // 尝试将内容写入文件
    match fs::write(file_path, &params.plan).await {
        Ok(_f) => {},
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("exec_plan error: {}", e)).into_response();
        }
   
    }
    // 执行 gsql 命令
    match execute_gsql() {
        Ok(output) => {
            let result = String::from_utf8_lossy(&output.stdout).to_string();
            info!("gsql execution result:\n{}", result);
            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/plain")
                .body(result.into())
                .unwrap()
        }
        Err(err) => {
            warn!("gsql execution failed: {}", err);
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("exec_plan error: {}", err)).into_response();
        }
    }
}

/// 执行 gsql 命令
fn execute_gsql() -> Result<std::process::Output, String> {
    // 构建命令 - 使用同步的 std::process::Command
    let output = Command::new("gsql")
        .args(&[
            "-d", DB_NAME,
            "-p", &DB_PORT.to_string(),
            "-U", DB_USER,
            "-f", "tmp_received_plan.sql"
        ])
        .stdout(Stdio::piped())  // 配置标准输出管道
        .stderr(Stdio::piped())  // 配置标准错误管道
        .output()
        .map_err(|e| format!("Failed to execute gsql: {}", e))?;

    // 检查执行状态
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("gsql command failed: {}", stderr));
    }

    Ok(output)
}

async fn get_cudesc(Query(params): Query<CUInfo>) -> Response {
    info!("Received request for CUDesc, rel: {}, col: {}", params.rel, params.col);

    // 1. 获取表名
    let rel_name = match get_relname(&params.rel).await {
        Ok(name) => name,
        Err(e) => {
            return generate_error_response(StatusCode::INTERNAL_SERVER_ERROR, &e);
        }
    };

    info!("Got relname: {}", rel_name);

    // 2. 获取CUDesc数据
    let col_id = params.col + 1; // `col` 是 0 基的
    let cudesc_data = match get_cudesc_data(&rel_name, col_id).await {
        Ok(data) => data,
        Err(e) => {
            return generate_error_response(StatusCode::INTERNAL_SERVER_ERROR, &e);
        }
    };
    
    let response = SuccessResponse {
        status: "success".to_string(),
        count: cudesc_data.len(),
        data: cudesc_data,
    };

    Json(response).into_response()
}
// 获取relname的函数
async fn get_relname(rel: &str) -> Result<String, String> {
    let rel_sql = "
        SELECT 'cstore.' || relname AS name
        FROM pg_class
        WHERE oid = (
            SELECT relcudescrelid
            FROM pg_class
            WHERE relname = $1 AND relnamespace = (
                SELECT oid FROM pg_namespace WHERE nspname = 'public'
            )
        )
    ";

    // 克隆 rel，使其在闭包中拥有自己的所有权
    let rel = rel.to_string(); // 或者使用 `rel.clone()`，这里我们用 `to_string` 将其转为 `String` 类型

    spawn_blocking(move || {
        let mut client = Client::connect(
            "host=localhost port=5432 user=candle password=Asly0824@ dbname=tpch_cs",
            NoTls,
        )
        .map_err(|e| format!("连接失败: {}", e))?;

        let rows = client.query(rel_sql, &[&rel]).map_err(|e| format!("查询失败: {}", e))?;
        
        if rows.is_empty() {
            return Err("未找到对应的relname".to_string());
        }

        let name: String = rows[0].try_get(0).map_err(|e| format!("数据提取失败: {}", e))?;
        Ok(name)
    })
    .await
    .map_err(|e| format!("任务执行失败: {}", e))?
}



// 获取CUDesc数据的函数
async fn get_cudesc_data(relname: &str, col_id: i32) -> Result<Vec<i32>, String> {
    // 这个查询可能需要动态处理，避免SQL注入
    // let query_sql = "SELECT * FROM " + relname + " WHERE col_id = $1 and cu_id != 0xfffffffe";
    let query_sql = format!("SELECT * FROM {} WHERE col_id = $1", relname);
    // let query_sql = "SELECT * FROM cstore.pg_cudesc_16463 WHERE col_id = $1";
    spawn_blocking(move || {
        let mut client = Client::connect(
            "host=localhost port=5432 user=candle password=Asly0824@ dbname=tpch_cs",
            NoTls,
        )
        .map_err(|e| format!("连接失败: {}", e))?;

        let rows = client
            .query(query_sql.as_str(), &[&col_id])
            .map_err(|e| format!("查询失败: {}", e))?;

        let mut results = Vec::new();
        for row in rows {
            let magic: i32 = row.try_get(8).map_err(|e| format!("数据提取失败: {}", e))?;
            results.push(magic);
        }
        Ok(results)
    })
    .await
    .map_err(|e| format!("任务执行失败: {}", e))?
}

// 生成错误响应
fn generate_error_response(status: StatusCode, message: &str) -> Response {
    let error_response = format!(
        r#"
        {{
            "status": "error",
            "message": "{}"
        }}
        "#,
        message
    );

    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(error_response.into())
        .unwrap()
}

// 404 fallback
async fn handler_404(uri: axum::http::Uri) -> impl IntoResponse {
    warn!(format!("404 Not Found: {}", uri));
    (StatusCode::NOT_FOUND, format!("No route found for {}", uri))
}

// 启动服务
#[tokio::main]
async fn main() {
    let app = Router::new()
        .route("/files/{*filename}", get(get_file))
        .route("/plan", get(exec_plan))
        .route("/CUDesc", get(get_cudesc))
        .fallback(handler_404);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    println!("Listening on http://{}", addr);
    axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app)
        .await
        .unwrap();
}
