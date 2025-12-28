"""
TradingView Full Content Scraper - IMPROVED VERSION
Crawl chi tiết từng bài viết idea từ TradingView user với robust error handling
"""

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.common.exceptions import TimeoutException, NoSuchElementException
from webdriver_manager.chrome import ChromeDriverManager
import requests
import json
import logging
from datetime import datetime, timedelta
import time
import schedule
from pathlib import Path
import re
import functools
import random
import dateparser

from config import N8N_WEBHOOK_URL, TRADINGVIEW_USERNAME, CRAWL_INTERVAL_HOURS

# Setup logging
log_dir = Path('/app/logs')
log_dir.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_dir / 'scraper.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ============================================
# RETRY MECHANISM
# ============================================

class RetryConfig:
    """Configuration cho retry mechanism"""
    MAX_RETRIES = 3
    BASE_DELAY = 2
    MAX_DELAY = 30
    EXPONENTIAL_BASE = 2
    JITTER = True


def retry_with_backoff(
    max_retries: int = RetryConfig.MAX_RETRIES,
    base_delay: float = RetryConfig.BASE_DELAY,
    max_delay: float = RetryConfig.MAX_DELAY,
    exponential_base: float = RetryConfig.EXPONENTIAL_BASE,
    exceptions: tuple = (Exception,),
):
    """Decorator để retry function với exponential backoff"""
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            
            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                
                except exceptions as e:
                    last_exception = e
                    
                    if attempt >= max_retries:
                        logger.error(f"❌ Max retries ({max_retries}) reached for {func.__name__}")
                        raise
                    
                    # Calculate delay
                    delay = min(
                        base_delay * (exponential_base ** attempt),
                        max_delay
                    )
                    
                    # Add jitter
                    if RetryConfig.JITTER:
                        delay = delay * (0.5 + random.random())
                    
                    logger.warning(
                        f"⚠️ {func.__name__} failed (attempt {attempt + 1}/{max_retries + 1}): {str(e)[:100]}"
                    )
                    logger.info(f"   Retrying in {delay:.2f}s...")
                    
                    time.sleep(delay)
            
            raise last_exception
        
        return wrapper
    return decorator


# ============================================
# TIME PARSING
# ============================================

def parse_relative_time(time_str):
    """Parse TradingView relative time format"""
    try:
        # Sử dụng dateparser
        parsed = dateparser.parse(time_str, settings={
            'RELATIVE_BASE': datetime.now(),
            'PREFER_DATES_FROM': 'past'
        })
        
        if parsed:
            return parsed
        
        # Fallback manual parsing
        time_str = time_str.lower()
        now = datetime.now()
        
        if 'minute' in time_str or 'min' in time_str:
            minutes = int(re.search(r'(\d+)', time_str).group(1))
            return now - timedelta(minutes=minutes)
        
        elif 'hour' in time_str:
            hours = int(re.search(r'(\d+)', time_str).group(1))
            return now - timedelta(hours=hours)
        
        elif 'day' in time_str:
            days = int(re.search(r'(\d+)', time_str).group(1))
            return now - timedelta(days=days)
        
        elif 'week' in time_str:
            weeks = int(re.search(r'(\d+)', time_str).group(1))
            return now - timedelta(weeks=weeks)
        
        elif 'month' in time_str:
            months = int(re.search(r'(\d+)', time_str).group(1))
            return now - timedelta(days=months*30)
        
        return now
        
    except Exception as e:
        logger.debug(f"Failed to parse time: {time_str} - {e}")
        return datetime.now()


# ============================================
# MAIN SCRAPER CLASS
# ============================================

class TradingViewRobustScraper:
    """Enhanced scraper với retry và robust extraction"""
    
    def __init__(self, webhook_url, username):
        self.webhook_url = webhook_url
        self.username = username
        self.profile_url = f"https://www.tradingview.com/u/{username}/"
        self.data_file = Path('/app/data/processed_ideas.json')
        self.failed_file = Path('/app/data/failed_ideas.json')
        self.processed_ids = self.load_processed_ids()
        self.driver = None
        self.error_stats = {
            'network': 0,
            'timeout': 0,
            'parsing': 0,
            'driver': 0,
            'other': 0
        }
    
    def load_processed_ids(self):
        """Load processed ideas IDs"""
        if self.data_file.exists():
            try:
                with open(self.data_file, 'r') as f:
                    return set(json.load(f))
            except:
                return set()
        return set()
    
    def save_processed_id(self, idea_id):
        """Save processed idea ID"""
        self.processed_ids.add(idea_id)
        self.data_file.parent.mkdir(exist_ok=True)
        with open(self.data_file, 'w') as f:
            json.dump(list(self.processed_ids), f, indent=2)
    
    def categorize_error(self, exception):
        """Phân loại lỗi"""
        error_str = str(exception).lower()
        
        if any(x in error_str for x in ['connection', 'network', 'resolve host']):
            return 'network'
        elif 'timeout' in error_str or isinstance(exception, TimeoutException):
            return 'timeout'
        elif any(x in error_str for x in ['parse', 'json', 'element']):
            return 'parsing'
        elif 'driver' in error_str or 'chrome' in error_str:
            return 'driver'
        else:
            return 'other'
    
    def setup_driver(self):
        """Setup Chrome driver"""
        logger.info("🔧 Setting up Chrome...")
        
        chrome_options = Options()
        chrome_options.add_argument('--headless=new')
        chrome_options.add_argument('--no-sandbox')
        chrome_options.add_argument('--disable-dev-shm-usage')
        chrome_options.add_argument('--disable-gpu')
        chrome_options.add_argument('--window-size=1920,1080')
        chrome_options.add_argument('--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36')
        chrome_options.add_argument('--disable-blink-features=AutomationControlled')
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        chrome_options.add_experimental_option('useAutomationExtension', False)
        chrome_options.add_argument('--disable-web-security')
        chrome_options.add_argument('--allow-running-insecure-content')
        chrome_options.add_argument('--disable-notifications')
        chrome_options.add_argument('--disable-popup-blocking')
        
        try:
            service = Service(ChromeDriverManager().install())
            self.driver = webdriver.Chrome(service=service, options=chrome_options)
            self.driver.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
            logger.info("✅ Chrome ready")
            return True
        except Exception as e:
            logger.error(f"❌ Failed to setup Chrome: {e}")
            return False
    
    def setup_driver_with_retry(self):
        """Setup driver với retry"""
        max_attempts = 3
        
        for attempt in range(max_attempts):
            try:
                logger.info(f"🔧 Setting up Chrome (attempt {attempt + 1}/{max_attempts})...")
                
                if self.driver:
                    try:
                        self.driver.quit()
                    except:
                        pass
                    self.driver = None
                
                if self.setup_driver():
                    return True
                
            except Exception as e:
                logger.error(f"   ❌ Setup failed: {e}")
                
                if attempt < max_attempts - 1:
                    delay = (attempt + 1) * 5
                    logger.info(f"   Retrying in {delay}s...")
                    time.sleep(delay)
        
        logger.error("❌ Failed to setup driver after all attempts")
        return False
    
    def close_driver(self):
        """Close browser"""
        if self.driver:
            try:
                self.driver.quit()
                logger.info("✅ Chrome closed")
            except:
                pass
    
    def clean_text(self, text):
        """Clean và normalize text"""
        if not text:
            return ""
        
        text = re.sub(r'\s+', ' ', text)
        text = re.sub(r'\n\s*\n\s*\n+', '\n\n', text)
        
        noise_patterns = [
            r'Share\s*Copy link\s*',
            r'Follow\s*Unfollow\s*',
            r'Add to favorites\s*',
            r'Click here to.*',
            r'Sign in.*Create account.*',
        ]
        
        for pattern in noise_patterns:
            text = re.sub(pattern, '', text, flags=re.IGNORECASE)
        
        return text.strip()
    
    def extract_content_robust(self, driver):
        """Multi-layer extraction với fallback strategy"""
        content = ""
        method_used = ""
        
        # METHOD 1: Data attributes
        try:
            selectors = [
                "[data-name='description']",
                "[data-role='description']",
                "[data-widget='idea-description']",
            ]
            
            for selector in selectors:
                try:
                    elem = driver.find_element(By.CSS_SELECTOR, selector)
                    text = elem.text.strip()
                    if len(text) > 100:
                        content = text
                        method_used = f"data-attribute: {selector}"
                        break
                except NoSuchElementException:
                    continue
        except Exception as e:
            logger.debug(f"Method 1 failed: {e}")
        
        # METHOD 2: Semantic structure
        if not content or len(content) < 100:
            try:
                main_containers = driver.find_elements(By.CSS_SELECTOR, "article, main, [role='article'], [role='main']")
                
                for container in main_containers:
                    divs = container.find_elements(By.TAG_NAME, "div")
                    
                    max_text = ""
                    for div in divs:
                        try:
                            if len(div.find_elements(By.TAG_NAME, "div")) > 10:
                                continue
                            
                            text = div.text.strip()
                            
                            if (len(text) > len(max_text) and 
                                len(text) > 200 and 
                                text.count('\n') > 2):
                                max_text = text
                        except:
                            continue
                    
                    if len(max_text) > len(content):
                        content = max_text
                        method_used = "semantic-structure"
                        
            except Exception as e:
                logger.debug(f"Method 2 failed: {e}")
        
        # METHOD 3: JavaScript extraction
        if not content or len(content) < 100:
            try:
                js_content = driver.execute_script("""
                    function findContentElement() {
                        let candidates = [];
                        const allDivs = Array.from(document.getElementsByTagName('div'));
                        
                        for (let div of allDivs) {
                            const className = div.className || '';
                            const text = (div.innerText || '').trim();
                            
                            if (text.length < 200 || text.length > 10000) continue;
                            
                            let score = 0;
                            
                            if (/description/i.test(className)) score += 50;
                            if (text.length > 500 && text.length < 3000) score += 30;
                            else if (text.length >= 3000) score += 20;
                            
                            const lineBreaks = (text.match(/\\n/g) || []).length;
                            if (lineBreaks > 3) score += 20;
                            
                            const nestedDivs = div.querySelectorAll('div').length;
                            if (nestedDivs < 5) score += 10;
                            
                            const keywords = ['chart', 'price', 'support', 'resistance', 'analysis', 'target', 'trend'];
                            const hasKeywords = keywords.some(kw => text.toLowerCase().includes(kw));
                            if (hasKeywords) score += 15;
                            
                            if (score > 50) {
                                candidates.push({ score: score, text: text });
                            }
                        }
                        
                        candidates.sort((a, b) => b.score - a.score);
                        
                        if (candidates.length > 0) {
                            return candidates[0].text;
                        }
                        
                        const metaDesc = document.querySelector('meta[property="og:description"]');
                        if (metaDesc) {
                            return metaDesc.getAttribute('content');
                        }
                        
                        return '';
                    }
                    
                    return findContentElement();
                """)
                
                if js_content and len(js_content) > len(content):
                    content = js_content
                    method_used = "javascript-smart-extraction"
                    
            except Exception as e:
                logger.debug(f"Method 3 failed: {e}")
        
        if not content or len(content) < 100:
            logger.warning("All extraction methods failed")
            method_used = "failed"
        
        content = self.clean_text(content)
        
        logger.info(f"   📄 Extracted {len(content)} chars using: {method_used}")
        
        return content, method_used
    
    def get_idea_urls_with_time(self, max_ideas=15, max_age_hours=48):
        """Lấy ideas với timestamp, filter theo thời gian"""
        logger.info(f"🌐 Loading profile: {self.profile_url}")
        logger.info(f"   Filters: max={max_ideas}, max_age={max_age_hours}h")
        
        try:
            self.driver.get(self.profile_url)
            
            try:
                WebDriverWait(self.driver, 10).until(
                    EC.presence_of_element_located((By.CSS_SELECTOR, "[data-name='user-ideas'], .tv-user-ideas"))
                )
                logger.info("   ✅ Ideas section loaded")
            except TimeoutException:
                logger.warning("   ⚠️ Ideas section not found, waiting...")
                time.sleep(5)
            
            logger.info("📜 Scrolling to load more ideas...")
            scroll_attempts = 5
            last_height = self.driver.execute_script("return document.body.scrollHeight")
            
            for i in range(scroll_attempts):
                self.driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
                time.sleep(2)
                
                new_height = self.driver.execute_script("return document.body.scrollHeight")
                if new_height == last_height:
                    logger.info(f"   Reached end after {i+1} scrolls")
                    break
                last_height = new_height
            
            logger.info("🔍 Extracting ideas with timestamps...")
            
            ideas_data = self.driver.execute_script("""
                function extractIdeas() {
                    const ideas = [];
                    const ideaContainers = document.querySelectorAll('[data-name*="idea"], .tv-widget-idea, .tv-feed-layout__card');
                    
                    for (const container of ideaContainers) {
                        try {
                            const link = container.querySelector('a[href*="/chart/"]');
                            if (!link) continue;
                            
                            const url = link.href;
                            const idMatch = url.match(/\\/chart\\/[^/]+\\/([A-Za-z0-9]+)/);
                            if (!idMatch) continue;
                            
                            const id = idMatch[1];
                            
                            let timeText = '';
                            const timeSelectors = [
                                '[data-name*="time"]',
                                '[class*="time"]',
                                'time',
                                'span[title]',
                                '.tv-widget-idea__timestamp'
                            ];
                            
                            for (const selector of timeSelectors) {
                                const timeElem = container.querySelector(selector);
                                if (timeElem) {
                                    timeText = timeElem.textContent || timeElem.getAttribute('title') || '';
                                    if (timeText.length > 5 && /ago|hour|day|week|minute/i.test(timeText)) {
                                        break;
                                    }
                                }
                            }
                            
                            if (!timeText) {
                                const allText = container.innerText;
                                const timeMatch = allText.match(/(\\d+\\s+(minute|hour|day|week|month)s?\\s+ago)/i);
                                if (timeMatch) {
                                    timeText = timeMatch[1];
                                }
                            }
                            
                            let title = '';
                            const titleElem = container.querySelector('a[href*="/chart/"], h3, h2, [data-name*="title"]');
                            if (titleElem) {
                                title = titleElem.textContent.trim();
                            }
                            
                            ideas.push({
                                id: id,
                                url: url,
                                title: title,
                                time_text: timeText
                            });
                            
                        } catch (e) {
                            console.error('Error extracting idea:', e);
                        }
                    }
                    
                    if (ideas.length === 0) {
                        const links = document.querySelectorAll('a[href*="/chart/"]');
                        
                        for (const link of links) {
                            const url = link.href;
                            const idMatch = url.match(/\\/chart\\/[^/]+\\/([A-Za-z0-9]+)/);
                            
                            if (idMatch) {
                                ideas.push({
                                    id: idMatch[1],
                                    url: url,
                                    title: link.textContent.trim(),
                                    time_text: ''
                                });
                            }
                        }
                    }
                    
                    const uniqueIdeas = [];
                    const seenIds = new Set();
                    
                    for (const idea of ideas) {
                        if (!seenIds.has(idea.id)) {
                            seenIds.add(idea.id);
                            uniqueIdeas.push(idea);
                        }
                    }
                    
                    return uniqueIdeas;
                }
                
                return extractIdeas();
            """)
            
            logger.info(f"   Found {len(ideas_data)} raw ideas")
            
            cutoff_time = datetime.now() - timedelta(hours=max_age_hours)
            valid_ideas = []
            
            for idea in ideas_data:
                try:
                    if idea['time_text']:
                        parsed_time = parse_relative_time(idea['time_text'])
                        idea['parsed_time'] = parsed_time
                        
                        if parsed_time < cutoff_time:
                            logger.debug(f"   Skipping old idea: {idea['id']} ({idea['time_text']})")
                            continue
                    else:
                        idea['parsed_time'] = datetime.now()
                    
                    valid_ideas.append(idea)
                    
                except Exception as e:
                    logger.warning(f"   Error processing idea {idea.get('id')}: {e}")
                    idea['parsed_time'] = datetime.now()
                    valid_ideas.append(idea)
            
            valid_ideas.sort(key=lambda x: x['parsed_time'], reverse=True)
            result = valid_ideas[:max_ideas]
            
            logger.info(f"📊 After filtering: {len(result)} ideas (within {max_age_hours}h)")
            
            for i, idea in enumerate(result[:5]):
                time_str = idea.get('time_text', 'unknown')
                logger.info(f"   {i+1}. {idea['title'][:50]} ({time_str})")
            
            return result
            
        except Exception as e:
            logger.error(f"❌ Error getting ideas: {e}", exc_info=True)
            return []
    
    @retry_with_backoff(
        max_retries=3,
        base_delay=3,
        exceptions=(TimeoutException, NoSuchElementException, Exception)
    )
    def scrape_idea_content(self, idea_url):
        """Scrape content với retry"""
        logger.info(f"📖 Reading idea: {idea_url}")
        
        try:
            self.driver.get(idea_url)
            
            try:
                WebDriverWait(self.driver, 10).until(
                    EC.presence_of_element_located((By.TAG_NAME, "article"))
                )
            except TimeoutException:
                time.sleep(5)
            
            time.sleep(3)
            
            idea = {
                'id': '',
                'title': '',
                'description': '',
                'full_content': '',
                'image_url': '',
                'author': self.username,
                'published_date': '',
                'url': idea_url,
                'symbol': '',
                'timeframe': '',
                'likes': 0,
                'comments': 0,
                'crawled_at': datetime.now().isoformat(),
                'extraction_method': ''
            }
            
            match = re.search(r'/chart/[^/]+/([A-Za-z0-9]+)', idea_url)
            if match:
                idea['id'] = match.group(1)
            
            # Extract TITLE
            title_methods = [
                ("CSS: h1", "h1.tv-chart-view__title, h1"),
                ("Meta OG", "meta[property='og:title']"),
                ("Meta Twitter", "meta[name='twitter:title']"),
                ("Data attr", "[data-name='title'], [data-role='title']"),
            ]
            
            for method_name, selector in title_methods:
                try:
                    if selector.startswith("meta"):
                        elem = self.driver.find_element(By.CSS_SELECTOR, selector)
                        title = elem.get_attribute('content')
                    else:
                        elem = self.driver.find_element(By.CSS_SELECTOR, selector)
                        title = elem.text.strip()
                    
                    if title and len(title) > 5:
                        idea['title'] = title
                        logger.info(f"   📌 Title: {title[:60]}")
                        break
                except NoSuchElementException:
                    continue
            
            # Extract CONTENT
            content, method = self.extract_content_robust(self.driver)
            
            if content and len(content) > 50:
                if idea['title'] and content.startswith(idea['title']):
                    content = content[len(idea['title']):].lstrip('\n -:')
                
                if len(content) > 500:
                    idea['description'] = content[:497] + "..."
                else:
                    idea['description'] = content
                
                idea['full_content'] = content
                idea['extraction_method'] = method
                
                preview = content[:150] + "..." if len(content) > 150 else content
                logger.info(f"   Preview: {preview}")
            else:
                logger.warning("   ⚠️ No content extracted")
                idea['description'] = "Content unavailable"
                idea['full_content'] = "Content unavailable"
                idea['extraction_method'] = "failed"
            
            # Extract IMAGE
            img_selectors = [
                "meta[property='og:image']",
                "meta[name='twitter:image']",
                "img.tv-chart-view__snapshot, img[alt*='chart' i]",
            ]
            
            for selector in img_selectors:
                try:
                    elem = self.driver.find_element(By.CSS_SELECTOR, selector)
                    
                    if selector.startswith("meta"):
                        img_url = elem.get_attribute('content')
                    else:
                        img_url = elem.get_attribute('src')
                    
                    if img_url and img_url.startswith('http'):
                        idea['image_url'] = img_url
                        logger.info(f"   🖼️ Image found")
                        break
                except NoSuchElementException:
                    continue
            
            # Extract METADATA
            symbol_match = re.search(r'/chart/([A-Z0-9]+)/', idea_url)
            if symbol_match:
                idea['symbol'] = symbol_match.group(1)
            
            timeframe_patterns = [
                r'\b(1H|2H|4H|6H|8H|12H|1D|1W|1M)\b',
                r'\b(Daily|Weekly|Monthly|Hourly|4-Hour|4H)\b'
            ]
            
            search_text = f"{idea['title']} {idea.get('full_content', '')}"
            
            for pattern in timeframe_patterns:
                match = re.search(pattern, search_text, re.IGNORECASE)
                if match:
                    idea['timeframe'] = match.group(1).upper()
                    break
            
            # Extract STATS
            try:
                stats_script = self.driver.execute_script("""
                    let stats = { likes: 0, comments: 0 };
                    
                    const likeBtn = document.querySelector('[data-name*="like"], button[aria-label*="like" i]');
                    if (likeBtn) {
                        const text = likeBtn.innerText || likeBtn.textContent;
                        const match = text.match(/(\\d+)/);
                        if (match) stats.likes = parseInt(match[1]);
                    }
                    
                    const commentBtn = document.querySelector('[data-name*="comment"], a[href*="#comment" i]');
                    if (commentBtn) {
                        const text = commentBtn.innerText || commentBtn.textContent;
                        const match = text.match(/(\\d+)/);
                        if (match) stats.comments = parseInt(match[1]);
                    }
                    
                    return stats;
                """)
                
                idea['likes'] = stats_script.get('likes', 0)
                idea['comments'] = stats_script.get('comments', 0)
                
            except Exception as e:
                logger.debug(f"Error getting stats: {e}")
            
            logger.info(f"   ✅ Scraping complete")
            return idea
            
        except Exception as e:
            logger.error(f"   ❌ Error scraping: {e}")
            raise
    
    @retry_with_backoff(
        max_retries=2,
        base_delay=5,
        exceptions=(requests.RequestException, TimeoutError)
    )
    def send_to_webhook(self, idea):
        """Send idea to n8n webhook với retry"""
        try:
            logger.info(f"📤 Sending: {idea['title'][:60]}")
            
            response = requests.post(
                self.webhook_url,
                json=idea,
                headers={'Content-Type': 'application/json'},
                timeout=30
            )
            
            logger.info(f"   Status: {response.status_code}")
            
            if response.status_code == 200:
                logger.info(f"   ✅ Success!")
                return True
            else:
                logger.error(f"   ❌ Failed: {response.text[:200]}")
                return False
                
        except Exception as e:
            logger.error(f"   ❌ Error: {e}")
            raise
    
    def save_failed_idea(self, idea, error):
        """Save failed idea to file"""
        try:
            self.failed_file.parent.mkdir(exist_ok=True)
            
            if self.failed_file.exists():
                with open(self.failed_file, 'r') as f:
                    failed_data = json.load(f)
            else:
                failed_data = []
            
            failed_data.append({
                'idea': idea,
                'error': error,
                'timestamp': datetime.now().isoformat()
            })
            
            with open(self.failed_file, 'w') as f:
                json.dump(failed_data, f, indent=2)
            
            logger.info(f"   💾 Saved to failed_ideas.json")
            
        except Exception as e:
            logger.error(f"   Failed to save failed idea: {e}")
    
    def retry_failed_ideas(self):
        """Retry các ideas đã fail"""
        if not self.failed_file.exists():
            return
        
        try:
            with open(self.failed_file, 'r') as f:
                failed_data = json.load(f)
            
            if not failed_data:
                return
            
            logger.info(f"🔄 Retrying {len(failed_data)} failed ideas...")
            
            success_count = 0
            still_failed = []
            
            for item in failed_data:
                idea = item['idea']
                
                try:
                    if self.send_to_webhook(idea):
                        self.save_processed_id(idea['id'])
                        success_count += 1
                        logger.info(f"   ✅ Retry success: {idea['id']}")
                    else:
                        still_failed.append(item)
                except Exception as e:
                    logger.error(f"   ❌ Retry failed: {idea['id']} - {e}")
                    still_failed.append(item)
                
                time.sleep(3)
            
            with open(self.failed_file, 'w') as f:
                json.dump(still_failed, f, indent=2)
            
            logger.info(f"✅ Retry complete: {success_count} recovered, {len(still_failed)} still failed")
            
        except Exception as e:
            logger.error(f"Error retrying failed ideas: {e}")
    
    def process_idea_safe(self, idea_data, index, total):
        """Process single idea với error handling"""
        idea_id = idea_data['id']
        idea_url = idea_data['url']
        
        logger.info(f"\n[{index}/{total}] Processing: {idea_id}")
        
        try:
            if idea_id in self.processed_ids:
                logger.info("   ⏭️ Already processed")
                return True, {'status': 'skipped', 'reason': 'already_processed'}
            
            try:
                idea = self.scrape_idea_content(idea_url)
            except Exception as scrape_error:
                logger.error(f"   ❌ Scraping failed: {scrape_error}")
                error_type = self.categorize_error(scrape_error)
                self.error_stats[error_type] += 1
                return False, {'status': 'failed', 'error': str(scrape_error)}
            
            if not idea or not idea.get('full_content') or len(idea['full_content']) < 100:
                logger.warning("   ⚠️ Invalid content")
                return False, {'status': 'failed', 'error': 'invalid_content'}
            
            idea['time_text'] = idea_data.get('time_text', '')
            if 'parsed_time' in idea_data:
                idea['parsed_time'] = idea_data['parsed_time'].isoformat()
            
            try:
                if self.send_to_webhook(idea):
                    self.save_processed_id(idea_id)
                    logger.info("   ✅ Successfully sent")
                    
                    delay = random.uniform(3, 8)
                    logger.info(f"   😴 Sleeping {delay:.1f}s...")
                    time.sleep(delay)
                    
                    return True, {'status': 'success'}
                else:
                    return False, {'status': 'failed', 'error': 'webhook_failed'}
                    
            except Exception as webhook_error:
                logger.error(f"   ❌ Webhook failed: {webhook_error}")
                self.save_failed_idea(idea, str(webhook_error))
                return False, {'status': 'failed', 'error': f'webhook: {str(webhook_error)}'}
        
        except Exception as e:
            logger.error(f"   ❌ Unexpected error: {e}", exc_info=True)
            error_type = self.categorize_error(e)
            self.error_stats[error_type] += 1
            return False, {'status': 'failed', 'error': f'unexpected: {str(e)}'}
        
        finally:
            time.sleep(2)
    
    def run(self):
        """Main workflow"""
        logger.info("=" * 80)
        logger.info("🚀 TradingView Robust Scraper")
        logger.info(f"👤 User: {self.username}")
        logger.info(f"📡 Webhook: {self.webhook_url}")
        logger.info("=" * 80)
        
        try:
            if not self.setup_driver_with_retry():
                logger.error("❌ Cannot setup driver")
                return
            
            self.retry_failed_ideas()
            
            ideas = self.get_idea_urls_with_time(max_ideas=15, max_age_hours=48)
            
            if not ideas:
                logger.warning("⚠️ No new ideas found")
                return
            
            logger.info(f"📊 Processing {len(ideas)} ideas...")
            
            results = {
                'success': 0,
                'skipped': 0,
                'failed': 0
            }
            
            for i, idea_data in enumerate(ideas, 1):
                success, result = self.process_idea_safe(idea_data, i, len(ideas))
                
                if success:
                    if result['status'] == 'success':
                        results['success'] += 1
                    elif result['status'] == 'skipped':
                        results['skipped'] += 1
                else:
                    results['failed'] += 1
            
            logger.info("=" * 80)
            logger.info("📊 SUMMARY")
            logger.info(f"   ✅ Success:  {results['success']}")
            logger.info(f"   ⏭️  Skipped:  {results['skipped']}")
            logger.info(f"   ❌ Failed:   {results['failed']}")
            logger.info(f"   📝 Total:    {len(ideas)}")
            logger.info("")
            logger.info("📊 ERROR STATS")
            for error_type, count in self.error_stats.items():
                if count > 0:
                    logger.info(f"   {error_type}: {count}")
            logger.info("=" * 80)
            
        except Exception as e:
            logger.error(f"❌ Fatal error: {e}", exc_info=True)
        
        finally:
            try:
                self.close_driver()
            except:
                pass


def main():
    """Main entry point"""
    logger.info("🐳 TradingView Robust Scraper Started")
    logger.info(f"⚙️  User: {TRADINGVIEW_USERNAME}, Interval: {CRAWL_INTERVAL_HOURS}h")
    
    if not N8N_WEBHOOK_URL:
        logger.error("❌ N8N_WEBHOOK_URL not configured!")
        return
    
    scraper = TradingViewRobustScraper(N8N_WEBHOOK_URL, TRADINGVIEW_USERNAME)
    
    logger.info("▶️  Running initial scrape...")
    scraper.run()
    
    schedule.every(CRAWL_INTERVAL_HOURS).hours.do(scraper.run)
    logger.info(f"⏰ Scheduled every {CRAWL_INTERVAL_HOURS} hours")
    
    while True:
        try:
            schedule.run_pending()
            time.sleep(60)
        except KeyboardInterrupt:
            logger.info("👋 Shutting down...")
            break
        except Exception as e:
            logger.error(f"❌ Scheduler error: {e}", exc_info=True)
            time.sleep(300)


if __name__ == "__main__":
    main()