"""Configuration, directory paths, and business rules for the startup ETL."""

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
EXTRACT_DIR = DATA_DIR / "extract"
TRANSFORM_DIR = DATA_DIR / "transform"
LOAD_DIR = DATA_DIR / "load"
HF_REPO_ID = "cnpjaberto/cnpj-dados-receita-brasil-2026-10"
RFB_BASE_URL = "https://dadosabertos.rfb.gov.br/CNPJ/dados_abertos_cnpj/"

# Ordered list of source URLs (primary RFB server first, then mirrors).
# Mirrors can be flat (containing Estabelecimentos0.zip directly) or
# follow the monthly folder layout (YYYY-MM/Estabelecimentos0.zip).
RFB_MIRROR_URLS = [
    "https://dadosabertos.rfb.gov.br/CNPJ/dados_abertos_cnpj/",
    # Add community mirrors below (e.g., Hugging Face / S3 / institutional):
    # "https://huggingface.co/datasets/<owner>/<repo>/resolve/main/",
]

# Simplified column layout for RFB CSV files (no header, ';' separator)
ESTABLISHMENTS_COLS = [
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_situacao_cadastral",
    "motivo_situacao_cadastral",
    "nome_cidade_exterior",
    "pais",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "tipo_logradouro",
    "logradouro",
    "numero",
    "complemento",
    "bairro",
    "cep",
    "uf",
    "municipio",
]

COMPANIES_COLS = [
    "cnpj_basico",
    "razao_social",
    "natureza_juridica",
    "qualificacao_responsavel",
    "capital_social",
    "porte_empresa",
    "ente_federativo_responsavel",
]

PARTNERS_COLS = [
    "cnpj_basico",
    "identificador_socio",
    "nome_socio",
    "cnpj_cpf_socio",
    "qualificacao_socio",
    "data_entrada_sociedade",
    "pais",
    "representante_legal",
    "nome_representante",
    "qualificacao_representante",
    "faixa_etaria",
]

# Core technology, SaaS, platform, and R&D CNAE codes (no punctuation)
CORE_TECH_CNAES = {
    "6201501",  # Custom computer program development
    "6202300",  # Customizable software development and licensing
    "6203100",  # Non-customizable software development and licensing
    "6311900",  # Data processing, hosting, and application service providers
    "6319400",  # Portals, content providers, and internet services
    "7490104",  # Intermediation and agency services (marketplaces)
    "7210000",  # Experimental R&D in physical and natural sciences
}

# Common legal natures for startups (no punctuation)
STARTUP_LEGAL_NATURES = {
    "2062",  # Limited Liability Company (LTDA)
    "2054",  # Privately Held Corporation (S.A. Fechada)
}

MEI_LEGAL_NATURE = "2135"  # Individual Entrepreneur (high PJ/MEI noise)

# Regex pattern for startup-related keywords in trade or legal names
STARTUP_KEYWORDS_PATTERN = (
    r"\b(tech|labs|app|cloud|pay|fin|hub|data|ai|ia|bio|health|"
    r"edtech|fintech|log|smart|digital|software|systems|platform)\b"
)

# Minimum score required to classify a company as a startup
STARTUP_SCORE_THRESHOLD = 4