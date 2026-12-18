//! Static image validation shared by the session manager and drivers. No file I/O.
use auriga_protocol::{Failure, FailureClass, ImageInput, Input};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use image::codecs::{gif::GifDecoder, jpeg::JpegDecoder, png::PngDecoder, webp::WebPDecoder};
use image::{AnimationDecoder, DynamicImage, ImageDecoder, ImageFormat, Limits};
use std::io::Cursor;

pub const MAX_BYTES: usize = 5 * 1024 * 1024;
pub const MAX_IMAGES: usize = 4;
pub const MAX_TOTAL: usize = 10 * 1024 * 1024;

fn invalid(reason: &str) -> Failure {
    Failure::new(FailureClass::ProviderError, reason)
}

/// Drivers accept only complete, inline payloads. Never let a CLI reopen a path.
pub fn validate_inline(input: &Input) -> Result<(), Failure> {
    if input.images.len() > MAX_IMAGES {
        return Err(invalid("too many images"));
    }
    let mut remaining = MAX_TOTAL;
    for image in &input.images {
        remaining -= check_inline(image, remaining.min(MAX_BYTES))?;
    }
    Ok(())
}

pub fn validate_image(image: &ImageInput) -> Result<(), Failure> {
    check_inline(image, MAX_BYTES).map(|_| ())
}

fn check_inline(image: &ImageInput, limit: usize) -> Result<usize, Failure> {
    let (Some(data), None) = (&image.data, &image.path) else {
        return Err(invalid("expected inline image data only"));
    };
    if data.len() > limit.div_ceil(3) * 4 {
        return Err(invalid("image size limit exceeded"));
    }
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| invalid("invalid image base64"))?;
    if bytes.len() > limit {
        return Err(invalid("image size limit exceeded"));
    }
    decode(&bytes, &image.media_type)?;
    Ok(bytes.len())
}

/// Re-encode only the file's pixels. The original path, metadata and any
/// non-image contents never enter the provider's request.
pub fn normalize_path_bytes(bytes: &[u8], media_type: &str) -> Result<ImageInput, Failure> {
    let pixels = decode(bytes, media_type)?;
    let mut buf = vec![0; MAX_BYTES];
    let mut out = Cursor::new(buf.as_mut_slice());
    pixels
        .write_to(&mut out, ImageFormat::Png)
        .map_err(|_| invalid("cannot encode image within 5 MiB"))?;
    let len = out.position() as usize;
    Ok(ImageInput::base64(
        "image/png",
        STANDARD.encode(&buf[..len]),
    ))
}

fn decode(bytes: &[u8], media_type: &str) -> Result<DynamicImage, Failure> {
    if bytes.is_empty() || bytes.len() > MAX_BYTES {
        return Err(invalid("empty image or image exceeds 5 MiB"));
    }
    let malformed = || invalid("invalid, mismatched or oversized image");
    let animated = || invalid("animated images are unsupported");
    let mut limits = Limits::default();
    limits.max_image_width = Some(8192);
    limits.max_image_height = Some(8192);
    limits.max_alloc = Some(128 * 1024 * 1024);
    let src = Cursor::new(bytes);
    // Some decoders recover truncated files. Check the container ending as
    // well as decoding pixels with the declared codec.
    let mut decoder: Box<dyn ImageDecoder + '_> = match media_type {
        "image/png" if bytes.ends_with(b"\0\0\0\0IEND\xaeB\x60\x82") => {
            let png = PngDecoder::with_limits(src, limits.clone()).map_err(|_| malformed())?;
            if png.is_apng().map_err(|_| malformed())? {
                return Err(animated());
            }
            Box::new(png)
        }
        "image/jpeg" if bytes.ends_with(b"\xff\xd9") => {
            Box::new(JpegDecoder::new(src).map_err(|_| malformed())?)
        }
        "image/webp"
            if bytes.len() >= 12 && bytes[4..8] == (bytes.len() as u32 - 8).to_le_bytes() =>
        {
            let webp = WebPDecoder::new(src).map_err(|_| malformed())?;
            if webp.has_animation() {
                return Err(animated());
            }
            Box::new(webp)
        }
        "image/gif" if bytes.ends_with(b";") => {
            let mut gif = GifDecoder::new(src).map_err(|_| malformed())?;
            gif.set_limits(limits).map_err(|_| malformed())?;
            let mut frames = gif.into_frames();
            let frame = frames
                .next()
                .ok_or_else(malformed)?
                .map_err(|_| malformed())?;
            if frames.next().is_some() {
                return Err(animated());
            }
            return Ok(DynamicImage::ImageRgba8(frame.into_buffer()));
        }
        _ => return Err(malformed()),
    };
    limits
        .reserve(decoder.total_bytes())
        .map_err(|_| malformed())?;
    decoder.set_limits(limits).map_err(|_| malformed())?;
    DynamicImage::from_decoder(decoder).map_err(|_| malformed())
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{Frame, RgbaImage, codecs::gif::GifEncoder};

    fn sample(format: ImageFormat) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        DynamicImage::new_rgb8(2, 1)
            .write_to(&mut buf, format)
            .unwrap();
        buf.into_inner()
    }

    #[test]
    fn static_formats_require_matching_mime_and_complete_data() {
        for format in [
            ImageFormat::Png,
            ImageFormat::Jpeg,
            ImageFormat::Gif,
            ImageFormat::WebP,
        ] {
            let mut bytes = sample(format);
            let mime = format.to_mime_type();
            validate_image(&ImageInput::base64(mime, STANDARD.encode(&bytes))).unwrap();
            let normalized = normalize_path_bytes(&bytes, mime).unwrap();
            assert_eq!(normalized.media_type, "image/png");
            validate_image(&normalized).unwrap();
            assert!(decode(&bytes, "application/octet-stream").is_err());
            bytes.pop();
            assert!(decode(&bytes, mime).is_err());
        }
        assert!(decode(&sample(ImageFormat::Jpeg), "image/png").is_err());
    }

    #[test]
    fn path_normalization_strips_file_metadata() {
        let mut jpeg = sample(ImageFormat::Jpeg);
        // Insert a JPEG comment after the start marker.
        jpeg.splice(2..2, b"\xff\xfe\0\x09private".iter().copied());
        let image = normalize_path_bytes(&jpeg, "image/jpeg").unwrap();
        let bytes = STANDARD.decode(image.data.unwrap()).unwrap();
        assert!(!bytes.windows(7).any(|w| w == b"private"));
        assert_eq!(decode(&bytes, "image/png").unwrap().width(), 2);
    }

    #[test]
    fn reject_invalid_or_ambiguous_inline_sources() {
        for data in ["", "%%%", "AAAA", "iVBORw0KGgo="] {
            assert!(validate_image(&ImageInput::base64("image/png", data)).is_err());
        }
        assert!(validate_image(&ImageInput::default()).is_err());
        let mut image = ImageInput::path("image/png", "/tmp/not-read");
        assert!(validate_image(&image).is_err());
        image.data = Some(STANDARD.encode(sample(ImageFormat::Png)));
        assert!(validate_image(&image).is_err());
    }

    #[test]
    fn reject_oversized_and_animated_inputs() {
        let mut png = Cursor::new(Vec::new());
        DynamicImage::new_rgb8(8193, 1)
            .write_to(&mut png, ImageFormat::Png)
            .unwrap();
        assert!(decode(png.get_ref(), "image/png").is_err());
        let mut gif = Vec::new();
        GifEncoder::new(&mut gif)
            .encode_frames((0..2).map(|_| Frame::new(RgbaImage::new(1, 1))))
            .unwrap();
        assert!(decode(&gif, "image/gif").is_err());

        let bytes = sample(ImageFormat::Png);
        let valid = ImageInput::base64("image/png", STANDARD.encode(&bytes));
        assert!(check_inline(&valid, bytes.len() - 1).is_err());
        let mut input = Input::text("hello");
        input.images = vec![valid; MAX_IMAGES + 1];
        assert!(validate_inline(&input).is_err());
        let oversized = ImageInput::base64("image/png", "A".repeat(MAX_BYTES.div_ceil(3) * 4 + 1));
        assert!(validate_image(&oversized).is_err());
    }
}
