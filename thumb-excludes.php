<?php
/**
 * Run with: wp eval-file thumb-excludes.php --path=/path/to/wordpress
 *
 * Prints the absolute path of every resized image (thumbnails, -scaled copies)
 * that `wp media regenerate --only-missing` will recreate with the same name and
 * dimensions. backup.py --restic leaves these out of the backup.
 *
 * Anything it can't be sure of stays in the backup: sizes no longer registered by
 * the theme/plugins, sizes whose dimensions have since changed, and images whose
 * original file is missing. Old post content links to these by filename, so a
 * thumbnail that would come back under a different name must be kept.
 */
$base = wp_upload_dir()['basedir'];
$sizes = wp_get_registered_image_subsizes();
$threshold = apply_filters('big_image_size_threshold', 2560, [0, 0], '', 0);
$ids = get_posts([
    'post_type' => 'attachment',
    'post_mime_type' => 'image',
    'post_status' => 'any',
    'posts_per_page' => -1,
    'fields' => 'ids',
]);

foreach ($ids as $id) {
    $m = wp_get_attachment_metadata($id);
    if (empty($m['file']) || empty($m['width'])) {
        continue;
    }
    $dir = $base . '/' . (dirname($m['file']) === '.' ? '' : dirname($m['file']) . '/');

    // Regenerate works from the original upload (pre "-scaled"), so predict from its dimensions.
    $orig = wp_get_original_image_path($id);
    if (!$orig || !file_exists($orig) || !($o = @getimagesize($orig))) {
        continue;
    }
    [$ow, $oh] = $o;

    if (!empty($m['original_image']) && $threshold) {
        $d = wp_constrain_dimensions($ow, $oh, $threshold, $threshold);
        if ($d[0] == $m['width'] && $d[1] == $m['height']) {
            echo $base, '/', $m['file'], "\n";
        }
    }

    foreach ($m['sizes'] ?? [] as $name => $s) {
        if (!isset($sizes[$name])) {
            continue;
        }
        $c = $sizes[$name];
        $d = image_resize_dimensions($ow, $oh, $c['width'], $c['height'], $c['crop']);
        if ($d && $d[4] == $s['width'] && $d[5] == $s['height']) {
            echo $dir, $s['file'], "\n";
        }
    }
}
