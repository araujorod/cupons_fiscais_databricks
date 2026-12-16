"""Converte uma foto HEIC/HEIF (padrão do iPhone) para JPEG.

As AI Functions do Databricks (ai_parse_document / ai_query) não leem HEIC, e o iPhone às vezes
salva HEIC mesmo com extensão .jpg. O sync_gdrive_to_volume.ps1 chama este script antes do envio.

Uso:  python converter_heic.py <origem> <destino.jpg>
Requer: pip install pillow pillow-heif
"""
import sys

import pillow_heif
from PIL import Image, ImageOps

pillow_heif.register_heif_opener()


def main(origem: str, destino: str) -> None:
    with Image.open(origem) as img:
        img = ImageOps.exif_transpose(img)  # respeita a rotação gravada pela câmera
        img.convert("RGB").save(destino, "JPEG", quality=92, optimize=True)
        print(f"{origem} -> {destino} ({img.size[0]}x{img.size[1]})")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("Uso: python converter_heic.py <origem> <destino.jpg>")
    main(sys.argv[1], sys.argv[2])
