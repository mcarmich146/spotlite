"""Portable, lossless TIFF settings."""
def tiff_options(crs):
    return dict(compress="deflate", zlevel=1, predictor=2, num_threads=2)
