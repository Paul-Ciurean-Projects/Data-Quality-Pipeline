from pathlib import Path
import re
root=Path(__file__).resolve().parents[1]
patterns=[r'(?<!\d)\d{12}(?!\d)',r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}',r'(?:AKIA|ASIA)[A-Z0-9]{16}',r'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----']
findings=[]
for p in root.rglob('*'):
    if not p.is_file() or any(x in p.relative_to(root).parts for x in ['.git','node_modules','cdk.out','.venv','__pycache__']): continue
    if p.suffix not in {'.py','.ts','.json','.md','.sql','.txt',''}: continue
    for i,line in enumerate(p.read_text(errors='replace').splitlines(),1):
        if any(re.search(x,line) for x in patterns): findings.append(f'{p.relative_to(root)}:{i}')
if findings: raise SystemExit('Review potential sensitive content: '+', '.join(findings))
print('No account-ID, email, access-key or private-key patterns found in scanned source files.')
