import pathlib
import requests
import time
import random
import logging
import hashlib
import urllib.parse
from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from typing import List, Dict, Optional, Set
import json
import os
import re
import threading
import queue
import sys

# --- 配置日志 ---
from pip._internal.network.utils import HEADERS

log_file_handler = logging.FileHandler('spider.log', encoding='utf-8')
log_stream_handler = logging.StreamHandler()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        log_file_handler,
        log_stream_handler
    ]
)
logger = logging.getLogger(__name__)
# --- 配置结束 ---


@dataclass
class ScrapedData:
    url: str
    title: str
    content: str
    timestamp: float = time.time()
    metadata: Dict = None
    body: str = ""
    footer_info: Dict = None
    raw_html: str = ""


# ======== 全局控制变量 ========
user_input_queue = queue.Queue()
stop_flag = False
SAVE_ENABLED = True
SAVE_FORMAT = "txt"  # 默认值，将在启动时被用户选择覆盖


def user_input_listener():
    """监听用户输入的后台线程"""
    global stop_flag, SAVE_ENABLED
    print("\n" + "="*50)
    print("⌨️  运行时可用命令：")
    print("   • 'q'      → 停止爬虫")
    print("   • 'toggle' → 开关文件保存")
    print("="*50 + "\n")
    while not stop_flag:
        try:
            user_input = input().strip().lower()
            user_input_queue.put(user_input)
        except EOFError:
            break
    logger.info("用户输入监听器退出。")


def select_save_format() -> str:
    """启动时让用户用数字选择保存格式"""
    print("\n" + "🔥 欢迎使用暴力多格式爬虫！".center(50, "="))
    print("请选择保存格式：")
    print("   [1] TXT 格式 → 人类可读，结构化文本")
    print("   [2] HTML格式 → 保留原始网页 + 元数据注释")
    print("   [3] JSON格式 → 结构化数据，便于程序处理")
    print("="*50)

    while True:
        choice = input("请输入 1 / 2 / 3 选择格式: ").strip()
        if choice == '1':
            return 'txt'
        elif choice == '2':
            return 'html'
        elif choice == '3':
            return 'json'
        else:
            print("⚠️  无效输入，请输入 1、2 或 3")


class BrutalSpider:
    def __init__(self,
                 start_urls: List[str],
                 max_workers: int = 12,
                 timeout: int = 7,
                 user_agents: List[str] = None):
        self.start_urls = start_urls
        self.max_workers = max_workers
        self.timeout = timeout

        self.user_agents = user_agents or [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.6099.130 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.6099.130 Safari/537.36"
        ]

        self.session = self._create_session()
        os.makedirs('data', exist_ok=True)

        self.to_visit: Set[str] = set(start_urls)
        self.visited: Set[str] = set()
        self.pages_crawled = 0
        self.lock = threading.Lock()

    def _create_session(self) -> requests.Session:
        session = requests.Session()
        session.headers.update({
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Connection": "keep-alive",
            "User-Agent": self._get_random_user_agent()
        })
        return session

    def _get_random_user_agent(self) -> str:
        return random.choice(self.user_agents)

    def _normalize_url(self, url: str, base_url: str) -> Optional[str]:
        try:
            joined_url = urllib.parse.urljoin(base_url, url)
            parsed = urllib.parse.urlparse(joined_url)
            if not parsed.scheme:
                parsed = parsed._replace(scheme='https')
            if not parsed.netloc:
                return None
            if parsed.scheme not in ['http', 'https']:
                return None
            normalized = parsed._replace(fragment='').geturl()
            return normalized
        except Exception as e:
            logger.debug(f"URL规范化失败 {url}: {e}")
            return None

    def fetch_page(self, url: str) -> Optional[str]:
        global stop_flag
        if stop_flag:
            return None
        try:
            self.session.headers["User-Agent"] = self._get_random_user_agent()
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
            response.encoding = response.apparent_encoding
            logger.info(f"✅ 成功获取: {url}")
            return response.text
        except Exception as e:
            logger.warning(f"❌ 获取失败 {url}: {str(e)}")
            return None

    def parse_page(self, url: str, html: str) -> Optional[ScrapedData]:
        global stop_flag
        if stop_flag:
            return None
        try:
            soup = BeautifulSoup(html, 'html.parser')
            for script_or_style in soup(["script", "style"]):
                script_or_style.decompose()

            title = soup.find('title').get_text(strip=True) if soup.find('title') else "无标题"

            body_parts = []
            for tag in soup.find_all(['p', 'article', 'section', 'div']):
                text = tag.get_text(separator='\n', strip=True)
                if len(text) > 30:
                    body_parts.append(text)
            if not body_parts:
                body_parts = [soup.get_text(separator='\n', strip=True)[:3000]]

            body_content = "\n\n".join(body_parts).strip()

            found_links = set()
            for link_tag in soup.find_all('a', href=True):
                raw_href = link_tag['href']
                normalized = self._normalize_url(raw_href, url)
                if normalized:
                    found_links.add(normalized)

            with self.lock:
                new_links = found_links - self.visited - self.to_visit
                self.to_visit.update(new_links)

            data = ScrapedData(
                url=url,
                title=title,
                content=body_content,
                body=body_content,
                raw_html=html,
                metadata={
                    "抓取时间": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "来源URL": url,
                    "原始标题": title,
                    "保存格式": SAVE_FORMAT
                },
                footer_info={
                    "发现链接数": len(found_links),
                    "新加入队列": len(new_links),
                    "正文长度": len(body_content)
                }
            )
            return data

        except Exception as e:
            logger.error(f"解析失败 {url}: {str(e)}")
            return None

    def _generate_safe_filename(self, identifier: str, extension: str) -> str:
        hash_obj = hashlib.md5(identifier.encode('utf-8'))
        return f"data/{hash_obj.hexdigest()[:16]}.{extension}"

    # ============ 三种保存方法 ============

    def save_as_txt(self, data: ScrapedData) -> bool:
        filename = self._generate_safe_filename(data.url, 'txt')
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                f.write("[头部 - 元数据]\n" + "="*40 + "\n")
                for k, v in data.metadata.items():
                    f.write(f"{k}: {v}\n")
                f.write("\n[身体 - 正文内容]\n" + "="*40 + "\n")
                f.write(data.body)
                f.write("\n\n[尾部 - 附加信息]\n" + "="*40 + "\n")
                for k, v in data.footer_info.items():
                    f.write(f"{k}: {v}\n")
            logger.info(f"📄 TXT已保存: {filename}")
            return True
        except Exception as e:
            logger.error(f"TXT保存失败 {data.url}: {e}")
            return False

    def save_as_html(self, data: ScrapedData) -> bool:
        filename = self._generate_safe_filename(data.url, 'html')
        try:
            meta_comment = f"""
<!-- ========== 爬虫元数据 ==========
抓取时间: {data.metadata['抓取时间']}
来源URL: {data.metadata['来源URL']}
标题: {data.metadata['原始标题']}
正文长度: {data.footer_info['正文长度']}
发现链接数: {data.footer_info['发现链接数']}
================================== -->
"""
            if '<head>' in data.raw_html:
                modified_html = data.raw_html.replace('<head>', f'<head>\n{meta_comment}', 1)
            elif '<body>' in data.raw_html:
                modified_html = data.raw_html.replace('<body>', f'<body>\n{meta_comment}', 1)
            else:
                modified_html = meta_comment + "\n" + data.raw_html

            with open(filename, 'w', encoding='utf-8') as f:
                f.write(modified_html)
            logger.info(f"🌐 HTML已保存: {filename}")
            return True
        except Exception as e:
            logger.error(f"HTML保存失败 {data.url}: {e}")
            return False

    def save_as_json(self, data: ScrapedData) -> bool:
        filename = self._generate_safe_filename(data.url, 'json')
        try:
            data_dict = asdict(data)
            data_dict.pop('raw_html', None)  # 不保存原始HTML避免文件过大

            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data_dict, f, ensure_ascii=False, indent=2)
            logger.info(f"🧩 JSON已保存: {filename}")
            return True
        except Exception as e:
            logger.error(f"JSON保存失败 {data.url}: {e}")
            return False

    def save_data(self, data: ScrapedData) -> bool:
        global SAVE_FORMAT, SAVE_ENABLED
        if not SAVE_ENABLED:
            logger.debug("💾 保存已关闭，跳过。")
            return True

        save_func_map = {
            "txt": self.save_as_txt,
            "html": self.save_as_html,
            "json": self.save_as_json
        }

        save_func = save_func_map.get(SAVE_FORMAT, self.save_as_txt)
        return save_func(data)

    def crawl_single_page(self, url: str) -> bool:
        global stop_flag
        if stop_flag or url in self.visited:
            return False

        with self.lock:
            if url in self.visited:
                return False
            self.visited.add(url)
            self.pages_crawled += 1

        logger.info(f"🌐 正在处理 #{self.pages_crawled}: {url}")
        html = self.fetch_page(url)
        if not html:
            return False

        data = self.parse_page(url, html)
        if data:
            success = self.save_data(data)
            if success:
                logger.info(f"✔️  完成处理: {url} → 格式: {SAVE_FORMAT.upper()}")
            return True
        return False

    def run(self):
        global stop_flag, SAVE_ENABLED

        input_thread = threading.Thread(target=user_input_listener, daemon=True)
        input_thread.start()

        logger.info(f"🚀 爬虫启动！保存格式: {SAVE_FORMAT.upper()}")

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            while not stop_flag:
                # 处理用户命令
                try:
                    while not user_input_queue.empty():
                        cmd = user_input_queue.get_nowait()
                        if cmd == 'q':
                            stop_flag = True
                            logger.info("🛑 收到停止指令，正在清理...")
                        elif cmd == 'toggle':
                            SAVE_ENABLED = not SAVE_ENABLED
                            logger.info(f"🔄 文件保存已{'开启' if SAVE_ENABLED else '关闭'}")
                        else:
                            logger.info(f"⌨️  未知命令: '{cmd}'。可用命令: q, toggle")
                except queue.Empty:
                    pass

                current_batch = []
                with self.lock:
                    urls_list = list(self.to_visit)
                    for url in urls_list[:self.max_workers * 3]:
                        if url not in self.visited:
                            current_batch.append(url)
                            self.to_visit.discard(url)

                if not current_batch:
                    time.sleep(0.5)
                    continue

                futures = {executor.submit(self.crawl_single_page, url): url for url in current_batch}
                logger.info(f"🧵 提交 {len(futures)} 个任务")

                try:
                    for future in as_completed(futures, timeout=5):
                        url = futures[future]
                        try:
                            future.result()
                        except Exception as e:
                            logger.error(f"任务异常 {url}: {e}")
                except Exception as e:
                    logger.debug(f"as_completed超时或异常: {e}")

        logger.info(f"🏁 爬虫停止。共处理 {self.pages_crawled} 页。最终格式: {SAVE_FORMAT.upper()}")


if __name__ == "__main__":
    # ========== 启动前：选择保存格式 ==========
    SAVE_FORMAT = select_save_format()
    print(f"\n✅ 已选择保存格式: {SAVE_FORMAT.upper()}\n")
    time.sleep(1)

    # ========== 配置起始URL ==========
    START_URLS = [
        "https://news.163.com/",
        "https://www.sina.com.cn/",
        "https://www.qq.com/",
        "https://www.ifeng.com/",
        "https://www.dles.cn/",
        "https://www.baidu.com/",
    ]

    spider = BrutalSpider(
        start_urls=START_URLS,
        max_workers=15,
        timeout=7
    )

    try:
        spider.run()
    except KeyboardInterrupt:
        logger.info("Ctrl+C 被捕获，正在停止...")
        stop_flag = True
    except Exception as e:
        logger.eror(f"💥 程序崩溃: {e}")
    finally:
        print(f"\n👋 爬虫结束！所有文件保存在 ./data/ 文件夹，格式为: {SAVE_FORMAT.upper()}")

def get_and_save(url, save_path):
    """通用下载函数：带进度条，失败自动抛异常"""
    save_path = pathlib.Path(save_path)
    save_path.parent.mkdir(parents=True, exist_ok=True)
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    save_path.write_bytes(r.content)
    print(f"  └─ {save_path}  ({len(r.content)/1024:.1f} KB)")

def grab_page(index_url, out_dir="site"):
    out_dir = pathlib.Path(out_dir)
    out_dir.mkdir(exist_ok=True)

    # 1. 拉主页面
    html_rsp = requests.get(index_url, headers=HEADERS, timeout=20)
    html_rsp.raise_for_status()
    soup = BeautifulSoup(html_rsp.text, "lxml")

    # 2. 收集全部外链
    assets = []
    # CSS
    for tag in soup.select('link[rel="stylesheet"]'):
        assets.append(("css", tag["href"]))
    # JS
    for tag in soup.select('script[src]'):
        assets.append(("js", tag["src"]))
    # 图片
    for tag in soup.select('img[src]'):
        assets.append(("img", tag["src"]))

    # 3. 统一下载并替换路径
    for kind, old_link in assets:
        abs_url = urllib.urljoin(index_url, old_link)          # 补全 //host/a.css 或 /a.css
        local_name = pathlib.Path(urllib.urlparse(abs_url).path).name or "index"
        if kind == "css":
            local_path = out_dir / "css" / local_name
        elif kind == "js":
            local_path = out_dir / "js" / local_name
        else:
            local_path = out_dir / "img" / local_name

        # 下载
        try:
            get_and_save(abs_url, local_path)
        except Exception as e:
            print(f"  └─ skip {abs_url}  ({e})")
            continue

        # 替换 HTML 中的引用
        new_rel = str(local_path.relative_to(out_dir)).replace("\\", "/")
        if kind == "css":
            tag["href"] = new_rel
        elif kind == "js":
            tag["src"] = new_rel
        else:
            tag["src"] = new_rel

    # 4. 保存改造后的 HTML
    index_file = out_dir / "index.html"
    index_file.write_text(str(soup), encoding="utf-8")
    print(f"\n✅ 抓取完成，文件已保存到 {index_file.absolute()}")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python grabber.py  https://example.com")
        sys.exit(1)
    grab_page(sys.argv[1])