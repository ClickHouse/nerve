import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ImageViewerHost, collectGroup } from './ImageViewerHost';
import { imageLinkProps, isRasterImagePath } from '../../utils/imageLinks';

/** jsdom loads no images: this one "loads" at once with a fixed size, or fails for URLs with `broken`. */
class FakeImage {
  naturalWidth = 640;
  naturalHeight = 480;
  onload: (() => void) | null = null;
  onerror: (() => void) | null = null;
  set src(value: string) {
    queueMicrotask(() => (value.includes('broken') ? this.onerror?.() : this.onload?.()));
  }
}

beforeEach(() => {
  vi.stubGlobal('Image', FakeImage);
});
afterEach(() => {
  vi.unstubAllGlobals();
});

function Message({ urls, role = 'user' }: { urls: string[]; role?: string }) {
  return (
    <div data-role={role}>
      {urls.map(u => (
        <a key={u} {...imageLinkProps(u, u.split('/').pop()!)}>
          <img src={u} alt={u.split('/').pop()} />
        </a>
      ))}
    </div>
  );
}

async function clickImage(name: string, init?: MouseEventInit) {
  const link = screen.getByRole('img', { name }).closest('a')!;
  await act(async () => {
    fireEvent.click(link, { button: 0, ...init });
  });
  return link;
}

describe('imageLinkProps', () => {
  it('links to the inline image and to an attachment for Download', () => {
    expect(imageLinkProps('/api/files/uploads/a1', 'a.png')).toMatchObject({
      href: '/api/files/uploads/a1',
      target: '_blank',
      'data-lightbox': '/api/files/uploads/a1',
      'data-lightbox-title': 'a.png',
      'data-lightbox-download': '/api/files/uploads/a1?download=1',
    });
    expect(imageLinkProps('/x?path=a.png&inline=1', 'a.png', '/x?path=a.png')['data-lightbox-download'])
      .toBe('/x?path=a.png');
  });

  it('knows raster images by extension, and SVG is not one', () => {
    expect(['a.png', 'b.JPG', 'c.jpeg', 'd.webp', 'e.gif'].every(isRasterImagePath)).toBe(true);
    expect(['a.svg', 'b.pdf', 'png', 'x.png.txt'].some(isRasterImagePath)).toBe(false);
  });
});

describe('ImageViewerHost', () => {
  it('opens a clicked chat image in the zoomable viewer instead of following the link', async () => {
    render(<><ImageViewerHost /><Message urls={['/api/files/uploads/a/shot.png']} /></>);
    const link = screen.getByRole('img', { name: 'shot.png' }).closest('a')!;
    let defaultPrevented = false;
    await act(async () => {
      defaultPrevented = !fireEvent.click(link, { button: 0 });
    });
    expect(defaultPrevented).toBe(true);
    const dialog = await screen.findByRole('dialog', { name: 'shot.png' });
    expect(dialog.querySelector('img')).toHaveAttribute('src', '/api/files/uploads/a/shot.png');
    expect(screen.getByRole('link', { name: 'Open original' })).toHaveAttribute('href', '/api/files/uploads/a/shot.png');
    expect(screen.getByRole('link', { name: 'Download' })).toHaveAttribute('href', '/api/files/uploads/a/shot.png?download=1');
    // A single image has nothing to step through.
    expect(screen.queryByRole('button', { name: 'Next picture' })).not.toBeInTheDocument();
  });

  it.each([['metaKey'], ['ctrlKey'], ['shiftKey']])('leaves a %s click to the browser (new tab)', async key => {
    render(<><ImageViewerHost /><Message urls={['/u/a.png']} /></>);
    await clickImage('a.png', { [key]: true });
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('steps through the images of the same message, not of others, and stops at the last', async () => {
    render(
      <>
        <ImageViewerHost />
        <Message urls={['/u/1.png', '/u/2.png', '/u/3.png']} />
        <Message urls={['/u/other.png']} role="assistant" />
      </>,
    );
    await clickImage('2.png');
    const first = await screen.findByRole('dialog', { name: '2.png' });
    expect(screen.getByText('2 / 3')).toBeInTheDocument();
    // Click after the picture takes focus, as a person does: a focus frame
    // that runs after the click uses the click's arrow.
    await waitFor(() => expect(within(first).getByRole('img', { name: '2.png' })).toHaveFocus());
    await userEvent.click(screen.getByRole('button', { name: 'Next picture' }));
    const dialog = await screen.findByRole('dialog', { name: '3.png' });
    expect(within(dialog).queryByRole('button', { name: 'Next picture' })).not.toBeInTheDocument();
    // The arrow that had focus went away: the other one takes it.
    await waitFor(() => expect(within(dialog).getByRole('button', { name: 'Previous picture' })).toHaveFocus());
    await userEvent.keyboard('n');
    expect(screen.getByRole('dialog', { name: '3.png' })).toBeInTheDocument();
    await userEvent.keyboard('p');
    // After a key, the new picture takes focus (a frame later), so the keys work at once.
    await waitFor(() => expect(within(dialog).getByRole('img', { name: '2.png' })).toHaveFocus());
  });

  it('closes on Escape', async () => {
    render(<><ImageViewerHost /><Message urls={['/u/a.png']} /></>);
    await clickImage('a.png');
    await screen.findByRole('dialog');
    await userEvent.keyboard('{Escape}');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('opens a file that does not load as an image in a tab instead', async () => {
    const open = vi.spyOn(window, 'open').mockImplementation(() => null);
    render(<><ImageViewerHost /><Message urls={['/u/broken.png']} /></>);
    await clickImage('broken.png');
    expect(open).toHaveBeenCalledWith('/u/broken.png', '_blank', 'noopener,noreferrer');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    open.mockRestore();
  });

  it('without file actions, closes on a file that does not load as an image and opens nothing', async () => {
    const open = vi.spyOn(window, 'open').mockImplementation(() => null);
    render(<><ImageViewerHost fileActions={false} /><Message urls={['/u/a.png', '/u/broken.png']} /></>);
    await clickImage('broken.png');
    await act(async () => {});
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    // A step to it from an image that loads closes the viewer too.
    await clickImage('a.png');
    const viewer = await screen.findByRole('dialog');
    expect(within(viewer).queryByRole('link')).toBeNull();
    await userEvent.click(within(viewer).getByRole('button', { name: /next/i }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(open).not.toHaveBeenCalled();
    open.mockRestore();
  });

  it('gives an SVG file with no size of its own the size of a CSS image, 300 × 150', async () => {
    class SizelessImage extends FakeImage {
      naturalWidth = 0;
      naturalHeight = 0;
    }
    vi.stubGlobal('Image', SizelessImage);
    render(<><ImageViewerHost /><Message urls={['/u/drawing.svg']} /></>);
    await clickImage('drawing.svg');
    const dialog = await screen.findByRole('dialog', { name: 'drawing.svg' });
    expect(dialog.querySelector('img')).toHaveStyle({ width: '300px', height: '150px' });
  });

  it('ignores clicks on ordinary links', async () => {
    render(<><ImageViewerHost /><a href="/x">plain</a></>);
    const notPrevented = fireEvent.click(screen.getByRole('link', { name: 'plain' }), { button: 0 });
    expect(notPrevented).toBe(true);
  });
});

describe('collectGroup', () => {
  it('takes the outermost group, so that a group in a chat is part of the chat', () => {
    const { container } = render(
      <div data-lightbox-group="">
        <div data-role="user"><a data-lightbox="/a" href="/a"><img alt="a" /></a></div>
        <div data-role="assistant">
          <div data-lightbox-group="">
            <a data-lightbox="/b" href="/b"><img alt="b" /></a>
          </div>
        </div>
      </div>,
    );
    const link = container.querySelector<HTMLAnchorElement>('a[data-lightbox="/b"]')!;
    const { images, index } = collectGroup(link);
    expect(images.map(i => i.src)).toEqual(['/a', '/b']);
    expect(index).toBe(1);
  });

  it('uses an explicit data-lightbox-group over the message', () => {
    const { container } = render(
      <div data-role="assistant">
        <div data-lightbox-group="">
          <a data-lightbox="/a" href="/a"><img alt="a" /></a>
        </div>
        <a data-lightbox="/b" href="/b"><img alt="b" /></a>
      </div>,
    );
    const link = container.querySelector<HTMLAnchorElement>('a[data-lightbox="/a"]')!;
    expect(collectGroup(link)).toEqual({ images: [{ src: '/a', title: 'a', download: link.href, link }], index: 0 });
  });
});
