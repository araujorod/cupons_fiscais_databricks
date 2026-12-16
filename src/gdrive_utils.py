"""Acesso ao Google Drive (API v3) com conta de serviço, usado pelos notebooks do pipeline.

A chave JSON da conta de serviço fica no Databricks Secrets (escopo `cupons_fiscais`,
chave `gdrive_service_account`) e a pasta do Drive precisa estar compartilhada com o
e-mail da conta de serviço como **Editor**.

Requer: google-auth (instalado via %pip nos notebooks) e, para fotos de iPhone, pillow-heif.
"""
from __future__ import annotations

import io
import json
import re

from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

API = "https://www.googleapis.com/drive/v3"
MIME_PASTA = "application/vnd.google-apps.folder"
ESCOPO_SECRETS = "cupons_fiscais"
CHAVE_SECRETS = "gdrive_service_account"
PASTA_LIDOS = "Cupons_Lidos"

# Arquivos aceitos na pasta do Drive (HEIC/HEIF são convertidos para JPEG)
EXTENSOES_DRIVE = re.compile(r"\.(jpe?g|png|pdf|heic|heif)$", re.IGNORECASE)


def criar_sessao(chave_json: str) -> AuthorizedSession:
    """Sessão HTTP autenticada com a conta de serviço (escopo Drive completo: ler, mover, renomear)."""
    credenciais = service_account.Credentials.from_service_account_info(
        json.loads(chave_json), scopes=["https://www.googleapis.com/auth/drive"]
    )
    return AuthorizedSession(credenciais)


def _escapar(texto: str) -> str:
    return texto.replace("\\", "\\\\").replace("'", "\\'")


def _listar(sessao: AuthorizedSession, consulta: str, campos: str) -> list[dict]:
    itens, token = [], None
    while True:
        resposta = sessao.get(
            f"{API}/files",
            params={
                "q": consulta,
                "fields": f"nextPageToken,files({campos})",
                "pageSize": 1000,
                "pageToken": token,
                "supportsAllDrives": True,
                "includeItemsFromAllDrives": True,
            },
        )
        resposta.raise_for_status()
        dados = resposta.json()
        itens.extend(dados.get("files", []))
        token = dados.get("nextPageToken")
        if not token:
            return itens


def localizar_pasta(sessao: AuthorizedSession, nome: str, pai: str | None = None) -> str:
    """Devolve o ID da pasta pelo nome (opcionalmente dentro de outra pasta)."""
    consulta = f"name = '{_escapar(nome)}' and mimeType = '{MIME_PASTA}' and trashed = false"
    if pai:
        consulta += f" and '{pai}' in parents"
    pastas = _listar(sessao, consulta, "id,name")
    if not pastas:
        raise LookupError(
            f"Pasta '{nome}' não encontrada no Google Drive. Ela foi compartilhada com a conta de serviço?"
        )
    if len(pastas) > 1:
        raise ValueError(
            f"Há {len(pastas)} pastas chamadas '{nome}' visíveis para a conta de serviço. "
            "Informe o ID da pasta no parâmetro gdrive_pasta_id."
        )
    return pastas[0]["id"]


def obter_ou_criar_subpasta(sessao: AuthorizedSession, nome: str, pai: str) -> str:
    try:
        return localizar_pasta(sessao, nome, pai)
    except LookupError:
        resposta = sessao.post(
            f"{API}/files",
            params={"supportsAllDrives": True, "fields": "id"},
            json={"name": nome, "mimeType": MIME_PASTA, "parents": [pai]},
        )
        resposta.raise_for_status()
        return resposta.json()["id"]


def listar_cupons(sessao: AuthorizedSession, pasta_id: str) -> list[dict]:
    """Arquivos de cupom diretamente na pasta (subpastas, como Cupons_Lidos, ficam de fora)."""
    consulta = f"'{pasta_id}' in parents and trashed = false and mimeType != '{MIME_PASTA}'"
    arquivos = _listar(sessao, consulta, "id,name,mimeType,size,modifiedTime")
    return [a for a in arquivos if EXTENSOES_DRIVE.search(a["name"])]


def baixar(sessao: AuthorizedSession, arquivo_id: str) -> bytes:
    resposta = sessao.get(f"{API}/files/{arquivo_id}", params={"alt": "media", "supportsAllDrives": True})
    resposta.raise_for_status()
    return resposta.content


def mover_e_renomear(sessao: AuthorizedSession, arquivo_id: str, novo_nome: str, de: str, para: str) -> None:
    resposta = sessao.patch(
        f"{API}/files/{arquivo_id}",
        params={"addParents": para, "removeParents": de, "supportsAllDrives": True, "fields": "id"},
        json={"name": novo_nome},
    )
    resposta.raise_for_status()


def eh_heic(conteudo: bytes) -> bool:
    """Fotos de iPhone podem ser HEIC mesmo com extensão .jpg: verifica a assinatura do arquivo."""
    return conteudo[4:8] == b"ftyp" and conteudo[8:12] in (b"heic", b"heix", b"hevc", b"mif1", b"msf1")


def converter_para_jpeg(conteudo: bytes) -> bytes:
    """Converte HEIC/HEIF para JPEG (as AI Functions do Databricks não leem HEIC)."""
    import pillow_heif
    from PIL import Image, ImageOps

    pillow_heif.register_heif_opener()
    with Image.open(io.BytesIO(conteudo)) as imagem:
        imagem = ImageOps.exif_transpose(imagem)  # respeita a rotação gravada pela câmera
        saida = io.BytesIO()
        imagem.convert("RGB").save(saida, "JPEG", quality=92, optimize=True)
        return saida.getvalue()


def nome_no_volume(nome_drive: str) -> str:
    """Nome do arquivo no Volume: .heic/.heif viram .jpg (o conteúdo é convertido)."""
    nome = nome_drive.replace("/", "_")
    base, _, extensao = nome.rpartition(".")
    if base and extensao.lower() in ("heic", "heif"):
        return f"{base}.jpg"
    return nome
