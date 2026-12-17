from pathlib import Path
import re
root=Path(__file__).resolve().parents[1]
source=(root/'evidence/streaming_console.txt').read_text(encoding='utf-8',errors='replace')
blocks=re.findall(r'-{20,}\nBatch: \d+\n-{20,}\n.*?only showing top 8 rows',source,re.S)
(root/'evidence/console_microbatches.txt').write_text('Source: evidence/streaming_console.txt\nExtraits consecutifs du sink console append, sans modification des lignes.\n\n'+'\n\n'.join(blocks[:3]),encoding='utf-8')
