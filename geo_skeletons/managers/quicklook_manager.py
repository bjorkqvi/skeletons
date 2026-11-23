from ..errors import ProjectionError
from .. import logger
from typing import Optional
import numpy as np
from pyproj import Transformer, CRS

COMPARE_COLORS = ['k','r','m','c','g','y']
COMPARE_MARKERS = ['.','x','*','s','h','o']

MAX_BINS = 25
MIN_BINS = 5

def determine_levels(vlim):
    """Determines plotting levels
    
    Allowed binds are (and preferred in this order)
    a) 1 
    b) multiples of 10
    c) Multiples of 5
    d) Multiples of 0.25
    e) 0.1, 0.01, ... etc.
    """
    vmin, vmax = vlim

    if vmin == 0 and vmax == 360:
        return np.arange(vmin, vmax, 15)
    elif np.logical_not(np.isclose(vlim, (-np.pi, np.pi))).sum() == 0:
        return np.arange(vmin, vmax, 15*np.pi/180)
    
    # Start out by trying bin size 1
    l0, l1 = np.floor(vmin), np.ceil(vmax)

    if int(l0) == int(l1):
        return np.arange(l0-1, l1+1, 1)

    res = 1
    nbins = (l1-l0)/res

    while nbins > MAX_BINS or nbins < MIN_BINS:
        res = (l1-l0)/nbins
        if nbins > MIN_BINS*10:
            res = res*10
        elif res>= 0.5:
            res = res/2
        elif res > 0.1:
            res = 0.1
        else:
            res = res/10
            
        l0, l1 =np.floor(vmin/res)*res, np.ceil(vmax/res)*res
        nbins = (l1-l0)/res

    levels = np.arange(l0, l1+res, res)
    return levels


class QuickLookManager:
    def __init__(self, skeleton):
        self.skeleton = skeleton
        self.cleanup()

    def plot_compare_grids(self, compare, proj, compare_colors: list[str]=None, compare_markers: list[str]=None, compare_sizes: list[float]=None, compare_labels: list[str] = None):
        """Plots points for grids that we want to compare to"""
        if compare is None or self.compare_plotted:
            return
        self.compare_plotted = True
        if not isinstance(compare, list):
            compare = [compare]
        
        compare_colors = compare_colors or COMPARE_COLORS
        compare_markers = compare_markers or COMPARE_MARKERS
        compare_sizes = compare_sizes or [5]*len(compare)
        compare_labels = compare_labels or [c.name for c in compare]
        if len(compare) > len(compare_colors):
            raise ValueError(f"Can't compare {len(compare)} skeletons since I only have {len(compare_colors)} defined colors!")

        
        
        for n, comp in enumerate(compare):
            if proj == 'crs' or proj is None and self.skeleton.core.is_projected():
                x, y = comp.xy(crs=self.skeleton.proj.crs())
            else:
                x, y = comp.lonlat()
            if comp.is_gridded() and comp.nx() == 2 and comp.ny()==2:
                xs = [x[0],x[1], x[3], x[2], x[0]]   # close the rectangle
                ys = [y[0], y[1], y[3], y[2],y[0]]
                #f"-{compare_colors[n]}"

                self.ax[self.n].plot(xs, ys, f"-{compare_colors[n]}",label=compare_labels[n], linewidth=2)
                # self.ax[self.n].set_xlim([x.min()-10000, x.max()+10000])
                # self.ax[self.n].set_ylim([y.min()-10000, y.max()+10000])
                #self.ax[self.n].scatter(x, y,c='r', s=10,marker=compare_markers[n],label=compare_labels[n])
            else:
                self.ax[self.n].scatter(x, y,c=compare_colors[n],s=compare_sizes[n], marker=compare_markers[n],label=compare_labels[n])
        
    # def _init_plot(self, number_of_sliders: int) -> None:
    #     import matplotlib.pyplot as plt
    #     from matplotlib.gridspec import GridSpec
    #     if not self.vars:
    #         self.fig, self.ax = plt.subplots(1, 1)
    #     else:
    #         cols = int(np.ceil(len(self.vars)**0.5))
    #         rows = int(np.ceil(len(self.vars)/cols))
    #         if number_of_sliders == 1:
            
    #             self.fig = plt.figure(figsize=(12, 8))
    #             outer = self.fig.add_gridspec(2, 1, height_ratios=[15, 1], hspace=0.05)

    #             # top area subdivided into rows x cols for your maps
    #             top = outer[0].subgridspec(rows, cols, hspace=0.3, wspace=0.2)
    #             axs = []
    #             for i in range(rows):
    #                 row_axes = []
    #                 for j in range(cols):
    #                     ax = self.fig.add_subplot(top[i, j])
    #                     row_axes.append(ax)
    #                 axs.append(row_axes)
    #             self.ax = np.array(axs)  # shape (rows, cols)

    #             # bottom control area (single axes you can hide)
    #             ax_controls = self.fig.add_subplot(outer[1])
    #             ax_controls.axis('off')
    #         elif number_of_sliders == 0:

    #             self.fig, self.ax = plt.subplots(rows, cols)

            
            
    #         self.ax = np.atleast_1d(self.ax).ravel()
    #         self.cbar = np.full(len(self.ax), None)
    #         self.cont = np.full(len(self.ax), None)
    #         self.arrows = np.full(len(self.ax), None)
    #         self.coast_added = np.full(len(self.ax), False)
            

    def init_plot(self, number_of_sliders: int) -> None:
        """
        Initialize figure and axes for plotting.

        number_of_sliders: 0..3
        0 -> no sliders (just subplots)
        1 -> bottom slider + buttons
        2 -> left vertical slider + bottom slider + buttons
        3 -> left vertical slider, right vertical slider + bottom slider + buttons

        Sets:
        self.fig, self.ax (np.array shaped (rows, cols)),
        self.controls_ax (bottom control area, or None),
        self.left_slider_ax, self.right_slider_ax (Axes for vertical sliders or None)
        """
        import matplotlib.pyplot as plt
        from matplotlib.gridspec import GridSpec
        import numpy as np

        # clamp input
        nsl = int(number_of_sliders)
        if nsl < 0:
            nsl = 0
        if nsl > 3:
            nsl = 3

        # if no variables, make a single axes
        if not getattr(self, "vars", None):
            self.fig, ax_single = plt.subplots(1, 1, figsize=(8, 6))
            self.ax = np.array([[ax_single]]).ravel()
            self.controls_ax = None
            self.left_slider_ax = None
            self.right_slider_ax = None
            return

        # compute subplot grid
        cols = int(np.ceil(len(self.vars) ** 0.5))
        rows = int(np.ceil(len(self.vars) / cols))

        # CASE 0: simple subplots, no extra room
        if nsl == 0:
            self.fig, axarr = plt.subplots(rows, cols, figsize=(12, 8))
            # ensure ndarray of shape (rows, cols)
            axarr = np.asarray(axarr)
            # When rows or cols == 1, reshape appropriately
            axarr = axarr.ravel()
            self.ax = axarr
            self.controls_ax = None
            self.left_slider_ax = None
            self.right_slider_ax = None
            self.cbar = np.full(len(self.ax), None)
            self.cont = np.full(len(self.ax), None)
            self.arrows = np.full(len(self.ax), None)
            self.coast_added = np.full(len(self.ax), False)
            
            return

        # CASES 1..3: create a gridspec with reserved slots
        # We'll create an outer GridSpec with 2 rows:
        #  - top row: where the maps live (possibly with reserved left/right slider columns)
        #  - bottom row: single control row for the centered slider + buttons
        #
        # For columns:
        #  - nsl == 1 : one column (no left/right slots)
        #  - nsl == 2 : two columns (left slider + main)
        #  - nsl == 3 : three columns (left slider + main + right slider)
        if nsl == 1:
            # one column: top area is full width, bottom is control row
            self.fig = plt.figure(figsize=(12, 8))
            outer = self.fig.add_gridspec(2, 1, height_ratios=[15, 1], hspace=0.05)

            # top area subdivided into rows x cols for the maps
            top = outer[0].subgridspec(rows, cols, hspace=0.3, wspace=0.2)
            axs = []
            for i in range(rows):
                row_axes = []
                for j in range(cols):
                    ax = self.fig.add_subplot(top[i, j])
                    row_axes.append(ax)
                axs.append(row_axes)
            self.ax = np.array(axs)

            # bottom control area (single axes to hold slider + buttons)
            self.controls_ax = self.fig.add_subplot(outer[1])
            self.controls_ax.axis('off')

            self.left_slider_ax = None
            self.right_slider_ax = None
          

        elif nsl == 2:
            # reserve left column for vertical slider, right column for main plots,
            # bottom row reserved for controls spanning both columns
            self.fig = plt.figure(figsize=(14, 8))
            outer = self.fig.add_gridspec(2, 2, height_ratios=[15, 1],
                                        width_ratios=[0.06, 0.94], hspace=0.05)

            # left top: slider area (one tall narrow axes)
            self.left_slider_ax = self.fig.add_subplot(outer[0, 0])
            # hide ticks etc; slider will be drawn in this axes
            self.left_slider_ax.set_xticks([])
            self.left_slider_ax.set_yticks([])
            # Do not turn axis completely off because Slider renders in the axes;
            # hide spines for a cleaner look:
            for spine in self.left_slider_ax.spines.values():
                spine.set_visible(False)

            # right top: subdivide into rows x cols for maps
            top = outer[0, 1].subgridspec(rows, cols, hspace=0.3, wspace=0.2)
            axs = []
            for i in range(rows):
                row_axes = []
                for j in range(cols):
                    ax = self.fig.add_subplot(top[i, j])
                    row_axes.append(ax)
                axs.append(row_axes)
            self.ax = np.array(axs)

            # bottom control area spanning both columns
            self.controls_ax = self.fig.add_subplot(outer[1, :])
            self.controls_ax.axis('off')

            self.right_slider_ax = None
          

        elif nsl == 3:
            # reserve left and right columns for vertical sliders, middle column for main plots,
            # bottom row spanning all three columns for controls
            self.fig = plt.figure(figsize=(16, 8))
            outer = self.fig.add_gridspec(2, 3, height_ratios=[15, 1],
                                        width_ratios=[0.06, 0.88, 0.06], hspace=0.05)

            # left slider area
            self.left_slider_ax = self.fig.add_subplot(outer[0, 0])
            self.left_slider_ax.set_xticks([])
            self.left_slider_ax.set_yticks([])
            for spine in self.left_slider_ax.spines.values():
                spine.set_visible(False)

            # right slider area
            self.right_slider_ax = self.fig.add_subplot(outer[0, 2])
            self.right_slider_ax.set_xticks([])
            self.right_slider_ax.set_yticks([])
            for spine in self.right_slider_ax.spines.values():
                spine.set_visible(False)

            # middle top: subdivide into rows x cols for maps
            top = outer[0, 1].subgridspec(rows, cols, hspace=0.3, wspace=0.2)
            axs = []
            for i in range(rows):
                row_axes = []
                for j in range(cols):
                    ax = self.fig.add_subplot(top[i, j])
                    row_axes.append(ax)
                axs.append(row_axes)
            self.ax = np.array(axs)

            # bottom control area spanning all columns
            self.controls_ax = self.fig.add_subplot(outer[1, :])
            self.controls_ax.axis('off')

        self.ax = np.atleast_1d(self.ax).ravel()
        self.cbar = np.full(len(self.ax), None)
        self.cont = np.full(len(self.ax), None)
        self.arrows = np.full(len(self.ax), None)
        self.coast_added = np.full(len(self.ax), False)
        return

    def determine_vlim(self):
        for var, var_dict in self.vars.items():
            # cmap = var_dict.get('cmap','viridis') 
            # if cmap == 'twilight':
            meta = self.skeleton.core.meta_parameter(var)
            if meta is not None and meta.dir_type() in  ['to', 'from']:
                self.vlim.append((0, 360))
            elif meta is not None and meta.dir_type() == 'math':
                self.vlim.append((-np.pi, np.pi))
            else:
                data = self.skeleton.get(var)
                vmin, vmax = (np.nanmin(data), np.nanmax(data))
                if self.skeleton.core.is_component(var):
                    twin_var = self.skeleton.core.find_twin_component(var)
                    twin_data = self.skeleton.get(twin_var)
                    vmin = np.minimum(vmin, np.nanmin(twin_data))
                    vmax = np.maximum(vmax, np.nanmax(twin_data))
                    vmax = np.maximum(np.abs(vmin), np.abs(vmax))
                    vmin = -vmax
                self.vlim.append((vmin, vmax))

    def determine_number_of_slider(self):
        coords = self.skeleton.core.coords('nonspatial')
        coords = self.skeleton.coord_squeeze(coords) # Only non-trivial dimensions
        if len(coords) > 3:
            raise Exception(f'Can have max 3 free coordinate with sliders, but the skeleton has {len(coords)}!')
        # if 'time' in self.skeleton.core.coords():
        #     number_of_sliders = 1
        #     slider_coords = ['time']
        # else:
        #     number_of_sliders = 0
        #     slider_coords = []

        return len(coords), coords

    def cleanup(self) -> None:
        """Cleans up the instance variables so next plot can start frech"""
        self.cbar = []
        self.cont = []
        self.ax = []
        self.fig = None
        self.n = 0
        self.vlim = []
        self.vars = []
        self.coast_collection = None
        self.coast_added = []
        self.corners = None
        self.compare_plotted = False
        

    def start(self, proj, compare: "Skeleton", contour: bool , mag: bool, dir: bool, arrows: bool, arrow_vars: dict[str, str], wrt: Optional[str], sparse: bool, show: bool, coastline: bool, res: str, compare_colors: list[str], compare_markers: list[str], compare_sizes: list[float], compare_labels:list[str]):
        import matplotlib.pyplot as plt
        from matplotlib.widgets import Slider, Button
        arrow_vars = arrow_vars or {}
        self.vars = self.determine_quicklook_variables(mag, dir, arrows, arrow_vars)
        
        number_of_sliders, slider_coords = self.determine_number_of_slider()

        self.init_plot(number_of_sliders)
        self.determine_vlim()

        self.ql_main(
            proj, compare, contour, mag, dir, arrows, arrow_vars,
            wrt, sparse, True, coastline, res,
            compare_colors, compare_markers, compare_sizes, compare_labels,t=0
        )
        if number_of_sliders == 0:
            plt.show()
            self.cleanup()
            return
       # Horizontal time slider placed inside the controls_ax bbox

        bb = self.controls_ax.get_position()   # bbox in figure coords
        left = bb.x0 + 0.12 * bb.width
        width = 0.76 * bb.width
        height = 0.6 * bb.height
        bottom = bb.y0 + 0.15 * bb.height
        ax_time = self.fig.add_axes([left, bottom, width, height])
        N = len(self.skeleton.time())
        self.bottom_slider = Slider(ax_time, slider_coords[0], valmin=0, valmax=N-1,
                                valinit=0, valstep=1, orientation='horizontal')

        # get the slider bbox so we can position buttons relative to it
        sbb = ax_time.get_position()

        # button sizes (in figure coords)
        btn_w = 0.08 * bb.width    # proportional to controls width
        btn_h = 0.6 * height       # a bit smaller than slider height
        spacing = 0.02 * bb.width  # space between buttons

        total_w = 2 * btn_w + spacing
        # center buttons under the slider
        btn_left = sbb.x0 + 0.5 * (sbb.width - total_w)
        # place buttons just below the slider with a small vertical gap
        btn_y = sbb.y0 - 1.5 * btn_h

        # create button axes (guaranteed not to overlap the slider)
        ax_prev = self.fig.add_axes([btn_left, btn_y, btn_w, btn_h])
        ax_next = self.fig.add_axes([btn_left + btn_w + spacing, btn_y, btn_w, btn_h])

        # create buttons and wire callbacks
        btn_prev = Button(ax_prev, '◀')
        btn_next = Button(ax_next, '▶')

        btn_prev.on_clicked(lambda e: self.bottom_slider.set_val(
            max(int(self.bottom_slider.val) - 1, int(self.bottom_slider.valmin))
        ))
        btn_next.on_clicked(lambda e: self.bottom_slider.set_val(
            min(int(self.bottom_slider.val) + 1, int(self.bottom_slider.valmax))
        ))

        # Left vertical slider (if reserved)
        if self.left_slider_ax is not None:
            # You can put Slider directly in that axes. If that axes is very narrow,
            # you can also create a slightly inset axes inside it:
            bb_left = self.left_slider_ax.get_position()
            inset_w = bb_left.width * 0.7
            inset_h = bb_left.height * 0.9
            inset_x = bb_left.x0 + 0.5*(bb_left.width - inset_w)
            inset_y = bb_left.y0 + 0.5*(bb_left.height - inset_h)
            ax_left_slider = self.fig.add_axes([inset_x, inset_y, inset_w, inset_h])
            M = 10  # replace with your number of levels or range
            self.left_slider = Slider(ax_left_slider, slider_coords[1], valmin=0, valmax=M-1,
                                    valinit=0, valstep=1, orientation='vertical')
            
            sbb = ax_left_slider.get_position()            # slider bbox in figure coords
            btn_w = min(0.9 * sbb.width, 0.04)             # button width (figure coords)
            btn_h = 0.18 * sbb.height                      # button height
            spacing = 0.06 * sbb.height                    # vertical spacing
            pad = 0.01                                     # gap between slider and buttons (fig coords)

            # place buttons to the left of the vertical slider
            btn_x = sbb.x0 - btn_w - pad
            cy = sbb.y0 + 0.5 * sbb.height
            top_y = cy + 0.5 * spacing
            bottom_y = cy - 0.5 * spacing - btn_h

            ax_left_up = self.fig.add_axes([btn_x, top_y, btn_w, btn_h])
            ax_left_down = self.fig.add_axes([btn_x, bottom_y, btn_w, btn_h])
            btn_left_up = Button(ax_left_up, '▲')
            btn_left_down = Button(ax_left_down, '▼')

            # wire callbacks with short lambdas (clamped)
            btn_left_up.on_clicked(lambda e: self.left_slider.set_val(
                min(int(self.left_slider.val) + 1, int(self.left_slider.valmax))
            ))
            btn_left_down.on_clicked(lambda e: self.left_slider.set_val(
                max(int(self.left_slider.val) - 1, int(self.left_slider.valmin))
            ))

            # keep references if you need them later
            # self.left_btn_up = btn_left_up
            # self.left_btn_down = btn_left_down

            # bring buttons forward so they are clickable above other artists
            ax_left_up.set_zorder(10)
            ax_left_down.set_zorder(10)
        # Right vertical slider (if reserved)
        if self.right_slider_ax is not None:
            bb_right = self.right_slider_ax.get_position()
            inset_w = bb_right.width * 0.7
            inset_h = bb_right.height * 0.9
            inset_x = bb_right.x0 + 0.5*(bb_right.width - inset_w)
            inset_y = bb_right.y0 + 0.5*(bb_right.height - inset_h)
            ax_right_slider = self.fig.add_axes([inset_x, inset_y, inset_w, inset_h])
            K = 5  # replace with your number of pressure levels or range
            self.right_slider = Slider(ax_right_slider, slider_coords[2], valmin=0, valmax=K-1,
                                    valinit=0, valstep=1, orientation='vertical')   

            sbb = ax_right_slider.get_position()
            btn_w = min(0.9 * sbb.width, 0.04)
            btn_h = 0.18 * sbb.height
            spacing = 0.06 * sbb.height
            pad = 0.01

            # place buttons to the right of the vertical slider
            btn_x = sbb.x1 + pad
            cy = sbb.y0 + 0.5 * sbb.height
            top_y = cy + 0.5 * spacing
            bottom_y = cy - 0.5 * spacing - btn_h

            ax_right_up = self.fig.add_axes([btn_x, top_y, btn_w, btn_h])
            ax_right_down = self.fig.add_axes([btn_x, bottom_y, btn_w, btn_h])
            btn_right_up = Button(ax_right_up, '▲')
            btn_right_down = Button(ax_right_down, '▼')

            btn_right_up.on_clicked(lambda e: self.right_slider.set_val(
                min(int(self.right_slider.val) + 1, int(self.right_slider.valmax))
            ))
            btn_right_down.on_clicked(lambda e: self.right_slider.set_val(
                max(int(self.right_slider.val) - 1, int(self.right_slider.valmin))
            ))

            self.right_btn_up = btn_right_up
            self.right_btn_down = btn_right_down

            ax_right_up.set_zorder(10)
            ax_right_down.set_zorder(10)
    
        #self.init_sliders()
        # # slider axes and widget
        # left = 0.15; width = 0.7; slider_h = 0.05
        # ax_slider = self.fig.add_axes([left, 0.06, width, slider_h*0.6])
        # N = len(self.skeleton.time())
        # slider = Slider(ax_slider, 'time', valmin=0, valmax=N-1, valinit=0, valstep=1)




        def on_slider(val):
            t = int(self.bottom_slider.val)
            if self.left_slider_ax is not None:
                val1 = int(self.left_slider.val)
            else:
                val1 = None
            if self.right_slider_ax is not None:
                val2 = int(self.right_slider.val)
            else:
                val2 = None
            #for a in self.ax:
            #    a.clear()   # clear previous plot
            # re-plot for selected time
            self.ql_main(
                proj, compare, contour, mag, dir, arrows, arrow_vars,
                wrt, sparse, True, coastline, res,
                compare_colors, compare_markers, compare_sizes, compare_labels, t=t, val1=val1, val2=val2
            )
            self.fig.canvas.draw_idle()


        
        self.bottom_slider.on_changed(on_slider)
        if self.left_slider_ax is not None:
            self.left_slider.on_changed(on_slider)
        if self.right_slider_ax is not None:
            self.right_slider.on_changed(on_slider)


        plt.show()
        self.cleanup()
    
    def ql_main(self, proj, compare: "Skeleton", contour: bool , mag: bool, dir: bool, arrows: bool, arrow_vars: dict[str, str], wrt: Optional[str], sparse: bool, show: bool, coastline: bool, res: str, compare_colors: list[str], compare_markers: list[str], compare_sizes: list[float], compare_labels:list[str], t:int, val1=int, val2=int):
        try:
            import matplotlib.pyplot as plt
        except ImportError as e:
            logger.log.info(f"Quicklook required matplotlib")
            raise e

        
        vars = self.determine_quicklook_variables(mag, dir, arrows,arrow_vars)
        
        # No data to plot: only plot points
        if not vars:
            if proj is None:
                x, y = self.skeleton.xy(native=True)
            elif proj =='lonlat':
                x, y = self.skeleton.lonlat()
            elif proj == 'crs':
                x, y = self.skeleton.xy()

            self.ax[0].scatter(x,y)
            self.plot_compare_grids(compare, proj, compare_colors, compare_markers, compare_sizes, compare_labels)
            
            __, labels = self.ax[0].get_legend_handles_labels()
            if any(lbl for lbl in labels if not lbl.startswith('_')):
                self.ax[0].legend(loc='upper right')
 
            return

        # Init plot
        
        if wrt not in ['crs', 'lonlat', None]:
            raise ValueError(f"Invalid value for 'wrt': {wrt}. Must be one of 'crs', 'lonlat', or None.")

        
        for n, (var, var_dict) in enumerate(vars.items()):
            self.n = n
            # Get data in rigth CRS and create corresponding string
            try:
                data = self.skeleton.get(var, wrt=wrt, squeeze=False)

                if wrt == 'crs':
                    wrt_str = ' with respect to CRS'
                elif wrt == 'lonlat':
                    wrt_str = ''
                elif self.skeleton.core.values_are_projected(var):
                    wrt_str = ' with respect to CRS'
                    wrt = 'crs'
                else:
                    wrt_str = ''
                    wrt = 'lonlat'
            except ProjectionError: # Data can't be rotated
                data = self.skeleton.get(var, wrt=None, squeeze=False)
                wrt_str = ''
            
            
            if not var_dict.get('is_arrow', False): # Normal data that will not be plotted as arrows
                if 'time' in self.skeleton.core.coords():
                    data = data[t,...]
                        
                # Set possible limits if plotting direction as magnitude
                cmap = var_dict.get('cmap','viridis') 
                if self.skeleton.is_gridded():
                    self.plot_gridded_data(data, proj, contour, cmap, res=res)
                else:
                    self.plot_point_data(data, proj, contour, cmap, res=res)

            # Add colorbar if necessary
            if self.cont[self.n] is not None and self.cbar[self.n] is None:
                self.cbar[self.n] = self.fig.colorbar(self.cont[self.n], ax=self.ax[self.n])
                param = self.skeleton.core.meta_parameter(var)
                if param is not None:
                    units = param.units()
                    if param.dir_type() == 'to':
                        units += ' to'
                    elif param.dir_type() == 'from':
                        units += ' from'
                else:
                    units = '?'
                if self.skeleton.core.is_direction(var) or self.skeleton.core.is_component(var):
                    self.cbar[self.n].set_label(f"{var} [{units}]{wrt_str}")
                else:
                    self.cbar[self.n].set_label(f"{var} [{units}]")

            # See if we need to plot arrow data. Can be either the data variable, or some other data that will be plotted on top of the data variable
            arrow_data, arrow_var = self.determine_arrow_data(var, var_dict, wrt, t)
            if arrow_data is not None:
                if self.skeleton.is_gridded():
                    self.quiver_gridded(arrow_data, proj, arrow_var, wrt_str, sparse) 
                else:
                    self.quiver_point(arrow_data, proj, arrow_var, wrt_str, sparse) 

            self.plot_compare_grids(compare, proj, compare_colors, compare_markers, compare_sizes, compare_labels)

            if coastline:
                self.add_coastline(proj)

            # Add titles, labels etc.
            if proj is None:
                self.ax[n].set_xlabel(self.skeleton.core.x_str)
                self.ax[n].set_ylabel(self.skeleton.core.y_str)
            elif proj == 'lonlat':
                self.ax[n].set_xlabel('longitude')
                self.ax[n].set_ylabel('latitude')
            elif proj == 'crs':
                self.ax[n].set_xlabel('x')
                self.ax[n].set_ylabel('y')

            title_str = f"{self.skeleton.name}"
            if 'time' in self.skeleton.core.coords():
                title_str += f": {self.skeleton.time(datetime=False)[t]}"
            self.ax[n].set_title(title_str)
            __, labels = self.ax[n].get_legend_handles_labels()
            if any(lbl for lbl in labels if not lbl.startswith('_')):
                self.ax[n].legend(loc='upper right')

    def determine_arrow_data(self, var, var_dict, wrt,t):
        arrow_var = var_dict.get('arrow_data', '')
        if var_dict.get('is_arrow', False):
            arrow_var = var
        if not arrow_var:
            return None, arrow_var
        
        if self.skeleton.core.is_direction(arrow_var):
            # Don't request a direction that is computed from components just to use it to compute components for quiver
            x_name = self.skeleton.core.get(arrow_var).x
            y_name = self.skeleton.core.get(arrow_var).y

            x_data = self.skeleton.get(x_name, wrt=wrt, squeeze=False)
            y_data = self.skeleton.get(y_name, wrt=wrt, squeeze=False)
            if 'time' in self.skeleton.core.coords():
                arrow_data = (x_data[t,...], y_data[t,...])
            else:
                arrow_data = (x_data, y_data)
        else:    
            arrow_data = self.skeleton.get(arrow_var, dir_type='math', wrt=wrt, squeeze=False)
            if 'time' in self.skeleton.core.coords():
                arrow_data = arrow_data[t,...]
            arrow_data = (arrow_data,)
        return arrow_data, arrow_var
            

    def plot_gridded_data(self, data: np.ndarray, proj: str, contour: bool, cmap: str, res: str):
        """This is called by the quicklook method of the Skelton class
        
        res [str]: 'low', 'med', 'high' or 'auto' (default)"""
        import matplotlib.pyplot as plt
        import matplotlib.colors as mcolors

        levels = determine_levels(self.vlim[self.n])

        if len(levels) < 2 and contour:
            logger.log.info(f'Need at least two levels to use contour. Setting to False.')
            contour = False
        if len(data.shape) == 1 and contour:
            logger.log.info(f'Need true 2D-data (not {data.shape}) to use contour. Setting to False.')
            contour=False

        cmap = plt.get_cmap(cmap, len(levels)-1)
        
        norm = mcolors.BoundaryNorm(boundaries=levels, ncolors=cmap.N, clip=True)

        if res == 'auto':        
            if self.skeleton.nx() < 200 and self.skeleton.ny() < 200:
                res = 'high'
            else:
                res = 'med'

        
        if not contour and len(data.shape) > 1 and res in ['low','med']:
            native_proj = False
            if proj is None:
                native_proj = True
            elif proj == 'lonlat' and not self.skeleton.core.is_projected():
                native_proj = True
            elif proj == 'xy' and self.skeleton.core.is_projected():
                native_proj = True
            
            if native_proj:
                xe = self.skeleton.edges('x', native=True)
                ye = self.skeleton.edges('y', native=True)
                
                
                if res == 'low':
                    stepx = int(self.skeleton.nx()/200)
                    stepy = int(self.skeleton.ny()/200)
                else:
                    stepx, stepy = (1, 1)

                if self.cont[self.n] is None:
                    extent = (xe[0], xe[1], ye[0], ye[1])
                    self.cont[self.n] = self.ax[self.n].imshow(data[::stepy, ::stepx], cmap=cmap,norm=norm, extent=extent, interpolation='nearest', origin='lower')
                else:
                    self.cont[self.n].set_data(data[::stepy, ::stepx])

                   
                return
        
        if proj is None:
            x, y = self.skeleton.x(native=True), self.skeleton.y(native=True)
        elif proj == 'lonlat':
            x, y = self.skeleton.longrid(), self.skeleton.latgrid()
        elif proj == 'xy':
            x, y = self.skeleton.xgrid(), self.skeleton.ygrid()

        if contour:
                self.cont[self.n] = self.ax[self.n].contourf(x,y,data, cmap=cmap, levels=levels, norm=norm)

        elif len(data.shape) == 1:
            if self.cont[self.n] is None:
                self.cont[self.n] = self.ax[self.n].scatter(x,y, c=data, s=10, cmap=cmap, norm=norm)
            else:
                self.cont[self.n].set_array(data)
        else:
            if self.cont[self.n] is None:
                # if self.corners is None:
                #     Xcorner, Ycorner = centers2d_to_corner_edges(x, y)
                #     self.corners = (Xcorner, Ycorner)
                # else:
                #     Xcorner, Ycorner = self.corners
                self.cont[self.n] = self.ax[self.n].pcolormesh(x, y, data, shading='auto',cmap=cmap,  norm=norm)
            else:
                self.cont[self.n].set_array(data)

        return 
    

    def plot_point_data(self, data: np.ndarray, proj: str, contour: bool, cmap: str,  res:str):
        """Plotting data from PointSkeletons
        
        res [str]: 'low', 'med', 'high' or 'auto' (default)"""
        levels = determine_levels(self.vlim[self.n])

        if len(levels) < 2 and contour:
            logger.log.info(f'Need at least two levels to use contour. Setting to False.')
            contour = False

        if proj is None:
            x, y = self.skeleton.xy(native=True)
        elif proj == 'lonlat':
            x, y = self.skeleton.lonlat()
        elif proj == 'xy':
            x, y = self.skeleton.xy()

        mask = np.logical_not(np.isnan(data))
        if contour and sum(mask)<3:
            contour = False

        if res == 'auto':
            if len(data) > 100_000:
                res = 'low'
            elif len(data) > 40_000:
                res = 'med'
            else:
                res = 'high'

        if contour:
            self.cont[self.n] = self.ax[self.n].tricontourf(x[mask], y[mask],data[mask], levels=levels, cmap=cmap)
        else:
            try:
                import matplotlib.colors as mcolors
                import matplotlib.pyplot as plt
            except ImportError as e:
                logger.log.info(f"Quicklook required matplotlib")
                raise e
            
            if cmap == 'viridis':
                cmap = plt.cm.viridis
            else:
                cmap = plt.cm.twilight

            norm = mcolors.BoundaryNorm(boundaries=levels, ncolors=cmap.N, clip=True)
            if res in ['low', 'med']:
                if res == 'low':
                    gridsize = 100
                else:
                    gridsize = 300
                self.cont[self.n] = self.ax[self.n].hexbin(x[mask], y[mask], C=data[mask], gridsize=gridsize, reduce_C_function=np.mean, cmap=cmap, norm=norm)
            elif len(x) >= 3:
                import matplotlib.tri as mtri
                tri = mtri.Triangulation(x, y)
                if self.cont[self.n] is None:   
                    self.cont[self.n] = self.ax[self.n].tripcolor(tri, data, shading='gouraud', cmap=cmap, norm=norm) 
                else:
                    self.cont[self.n].set_array(data)
            else:
                if self.cont[self.n] is None:   
                    self.cont[self.n] = self.ax[self.n].scatter(x, y,c=data, s=2,  cmap=cmap, norm=norm)
                else:
                    self.cont[self.n].set_array(data)

        return

    def quiver_gridded(self, arrow_data, proj, var, wrt_str, sparse):
        """Plots quiver arrows from gridded data"""
        if proj is None:
            xgrid, ygrid = self.skeleton.xgrid(native=True), self.skeleton.ygrid(native=True)
        elif proj == 'lonlat':
            xgrid, ygrid = self.skeleton.longrid(), self.skeleton.latgrid()
        elif proj == 'xy':
            xgrid, ygrid = self.skeleton.xgrid(), self.skeleton.ygrid()
        
        
        if sparse:
            if isinstance(sparse, bool):
                nr_of_points = 25
            else:
                nr_of_points = sparse
            # if len(arrow_data.shape) == 1:
            #     step = np.floor(len(arrow_data)/nr_of_points).astype(int)
            #     step = np.maximum(step, 1)
            #     arrow_data = arrow_data[::step]
            #     xgrid = xgrid[::step]
            #     ygrid = ygrid[::step]
            # else:
            xstep = np.floor(arrow_data[0].shape[1]/nr_of_points).astype(int)
            ystep = np.floor(arrow_data[0].shape[0]/nr_of_points).astype(int)
            xstep = np.maximum(xstep, 1)
            ystep = np.maximum(ystep, 1)
            if len(arrow_data)==2:
                arrow_data = (arrow_data[0][::ystep, ::xstep], arrow_data[1][::ystep, ::xstep])
            else:
                arrow_data = (np.cos(arrow_data[::ystep, ::xstep]), np.sin(arrow_data[::ystep, ::xstep]))
            xgrid = xgrid[::ystep, ::xstep]
            ygrid = ygrid[::ystep, ::xstep]

        if self.arrows[self.n] is None:
            self.arrows[self.n] = self.ax[self.n].quiver(xgrid, ygrid, arrow_data[0], arrow_data[1], label=f"{var}{wrt_str}")
        else:
            self.arrows[self.n].set_UVC(arrow_data[0], arrow_data[1], None)

        return


    def quiver_point(self, arrow_data, proj, var, wrt_str, sparse):
        """Plots quiver arrows from point data"""
        if proj is None:
            xgrid, ygrid = self.skeleton.xgrid(native=True), self.skeleton.ygrid(native=True)
        elif proj == 'lonlat':
            xgrid, ygrid = self.skeleton.longrid(), self.skeleton.latgrid()
        elif proj == 'xy':
            xgrid, ygrid = self.skeleton.xgrid(), self.skeleton.ygrid()
        if sparse:
            if isinstance(sparse, bool):
                nr_of_points = 500
            else:
                nr_of_points = sparse
            if len(arrow_data.shape) == 1:
                step = np.floor(len(arrow_data)/nr_of_points).astype(int)
                step = np.maximum(step, 1)
                if len(arrow_data)==2:
                    arrow_data = (arrow_data[0][::step],arrow_data[1][::step])
                else:
                    arrow_data = (np.cos(arrow_data[::step]), np.sin(arrow_data[::step]))
                xgrid = xgrid[::step]
                ygrid = ygrid[::step]
        if self.arrows[self.n] is None:
            self.arrows[self.n] = self.ax[self.n].quiver(xgrid, ygrid, arrow_data[0], arrow_data[1], label=f"{var}{wrt_str}")
        else:
            self.arrows[self.n].set_UVC(arrow_data[0], arrow_data[1], None)
        return


    @staticmethod
    def build_coast_segments(geoms, transformer):
        """ geoms: iterable of shapely geometries (LineString, MultiLineString,
            Polygon, MultiPolygon)
        transformer: function (x, y, z=None) -> (x2, y2) that applies projection
        returns: list of segments where each segment is an (M,2) numpy array
        """
        try:
            from shapely.ops import transform
        except ImportError as e:
            logger.log.info(f'Adding a coastline requires shapely')
            raise e
        segments = []
        for geom in geoms:
            proj_geom = transform(lambda x, y, z=None: transformer.transform(x, y), geom)

            if proj_geom.geom_type == 'LineString':
                x, y = proj_geom.xy
                segments.append(np.column_stack((x, y)))

            elif proj_geom.geom_type == 'MultiLineString':
                for part in proj_geom.geoms:
                    x, y = part.xy
                    segments.append(np.column_stack((x, y)))

            elif proj_geom.geom_type == 'Polygon':
                # exterior
                x, y = proj_geom.exterior.xy
                segments.append(np.column_stack((x, y)))
                # optional: include interior rings (holes)
                for interior in proj_geom.interiors:
                    xi, yi = interior.xy
                    segments.append(np.column_stack((xi, yi)))

            elif proj_geom.geom_type == 'MultiPolygon':
                for poly in proj_geom.geoms:
                    # exterior
                    x, y = poly.exterior.xy
                    segments.append(np.column_stack((x, y)))
                    for interior in poly.interiors:
                        xi, yi = interior.xy
                        segments.append(np.column_stack((xi, yi)))
            else:
                # handle other types if needed
                pass

        return segments


    def add_coastline(self, proj):
        """Adds a coastline to the plot. Requires that shapely and cartopy are installed"""
        if self.skeleton.proj.is_engineering():
            return        
        from matplotlib.collections import LineCollection

        try:
            import cartopy.feature as cfeature 
        except ImportError as e:
            logger.log.info(f'Adding a coastline requires cartopy')
            raise e


        # Determine to which CRS the coastline needs to be projected
        if proj is None and self.skeleton.core.is_projected():
            crs = self.skeleton.proj.crs()

        elif proj == "xy":
            crs = self.skeleton.proj.crs()
        else:
            crs = "EPSG:4326"

        if isinstance(crs, tuple):
            crs = crs_from_utm(crs)

        transformer = Transformer.from_crs("EPSG:4326", crs, always_xy=True)


        coast_feat = cfeature.NaturalEarthFeature('physical', 'coastline', '10m')
        geoms = list(coast_feat.geometries())

        if self.coast_collection is None:
            segments = self.build_coast_segments(geoms, transformer)
            self.coast_collection = segments
            
        lc = LineCollection(self.coast_collection, colors='k', linewidths=0.5, zorder=10)
        
        if not self.coast_added[self.n]:
            self.ax[self.n].add_collection(lc)
            if proj is None:
                self.ax[self.n].set_xlim(self.skeleton.edges('lon', native=True))
                self.ax[self.n].set_ylim(self.skeleton.edges('lat', native=True))
            elif proj == 'lonlat':
                self.ax[self.n].set_xlim(self.skeleton.edges('lon'))
                self.ax[self.n].set_ylim(self.skeleton.edges('lat'))
            elif proj == 'xy':
                self.ax[self.n].set_xlim(self.skeleton.edges('x'))
                self.ax[self.n].set_ylim(self.skeleton.edges('y'))
            self.coast_added[self.n] = True

        return 
    
    def determine_quicklook_variables(self, mag: bool, dir: bool, arrows: bool, arrow_vars: dict[str, str]) -> dict[str, dict]:
        """Determines which variables to plot and how to plot them (arrows etc)
        
        If mag = dir = arrows = False:
        Plot only normal data variables (components in case of e.g. wind)

        If mag = True:
        Plot only magnitudes
            If arrows = True:
                Plot quiver plot of direction on top of magnitude
        If dir = True:
        Plot directions as magnitudes with circular colormap

        If arrows = True:
        Plot quiver plots of directions
        """
        vars: dict[str, dict] = {}

        # If you turn off mag, also turn off arrows
        if mag is False and arrows is None:
            arrows = False

        # Defaults to True
        if arrows is None:
            arrows = True

        if mag is None:
            mag = True


        
        
        if mag or dir or arrows:
            for var in self.skeleton.core.magnitudes(): # Every direction is connected to a magnitude
                if self.skeleton.get(var, strict=True) is not None:
                    if mag:
                        vars[var] = {}
                    dirparam = self.skeleton.core.get(var).direction
                    if dirparam is not None:
                        if dir:
                            vars[dirparam.name] = {'cmap': 'twilight'}
                        if arrows and mag:
                            vars[var] = {'arrow_data': dirparam.name}
                        elif arrows:
                            vars[dirparam.name] = {'is_arrow': True}
    
        for var in self.skeleton.core.data_vars():
            # Don't plot components if magnitudes or directions are being plotted
            if (mag or dir) and self.skeleton.core.is_component(var):
                continue
            if self.skeleton.get(var, strict=True) is not None:
                vars[var] = {}
                if self.skeleton.core.get(var).dir_type is not None:
                    vars[var] = {'cmap': 'twilight'}
                elif self.skeleton.core.is_component(var):
                    vars[var] = {'cmap':'PuOr'}
                if arrow_vars.get(var) is not None:
                    vars[var] = {'arrow_data': arrow_vars.get(var)}
        
       
        return vars
    
def component_cmap():
    from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
    import matplotlib.pyplot as plt
    vir = plt.get_cmap('viridis')
    n = 128

    neg = vir.reversed()(np.linspace(0, 1, n))   # negative side, dark->light
    pos = vir(np.linspace(0, 1, n))              # positive side, light->dark
    mid = np.array([[0.95, 0.95, 0.95, 1.0]])    # neutral center (tweak brightness)

    colors = np.vstack([neg, mid, pos])
    cmap_div = LinearSegmentedColormap.from_list('viridis_div', colors)
    return cmap_div
    
def crs_from_utm(utm: tuple[int, str]) -> CRS:
    """Return a pyproj CRS for UTM zone (1..60) and band letter (C..X).
    Uses hemisphere implied by band (C..M => southern, N..X => northern).
    """

    zone, band = utm
    if not (1 <= zone <= 60):
        raise ValueError("Zone must be 1..60")
    band = band.upper()
    BAND_LETTERS = "CDEFGHJKLMNPQRSTUVWX"
    if band not in BAND_LETTERS:
        raise ValueError("Band must be one of " + ", ".join(BAND_LETTERS))
    hemisphere = "N" if BAND_LETTERS.index(band) >= BAND_LETTERS.index("N") else "S"
    epsg_base = 32600 if hemisphere == "N" else 32700
    epsg = epsg_base + zone
    return CRS.from_epsg(epsg)


def centers2d_to_corner_edges(xc, yc):
    """
    xc, yc: 2D arrays of shape (ny, nx) giving cell centers (projected coords).
    Returns Xc, Yc arrays of shape (ny+1, nx+1) giving corner coordinates.
    """
    xc = np.asarray(xc)
    yc = np.asarray(yc)
    ny, nx = xc.shape
    Xc = np.empty((ny+1, nx+1), dtype=xc.dtype)
    Yc = np.empty((ny+1, nx+1), dtype=yc.dtype)

    # interior corners: average surrounding 4 centers
    Xc[1:-1, 1:-1] = 0.25 * (xc[:-1, :-1] + xc[:-1, 1:] + xc[1:, :-1] + xc[1:, 1:])
    Yc[1:-1, 1:-1] = 0.25 * (yc[:-1, :-1] + yc[:-1, 1:] + yc[1:, :-1] + yc[1:, 1:])

    # edges: average adjacent centers (four-corner average reduces to midpoint for edges)
    # left/right columns of corners
    Xc[1:-1, 0]  = 0.5 * (xc[:-1, 0] + xc[1:, 0])
    Xc[1:-1, -1] = 0.5 * (xc[:-1, -1] + xc[1:, -1])
    Yc[1:-1, 0]  = 0.5 * (yc[:-1, 0] + yc[1:, 0])
    Yc[1:-1, -1] = 0.5 * (yc[:-1, -1] + yc[1:, -1])

    # top/bottom rows of corners
    Xc[0, 1:-1]  = 0.5 * (xc[0, :-1] + xc[0, 1:])
    Xc[-1, 1:-1] = 0.5 * (xc[-1, :-1] + xc[-1, 1:])
    Yc[0, 1:-1]  = 0.5 * (yc[0, :-1] + yc[0, 1:])
    Yc[-1, 1:-1] = 0.5 * (yc[-1, :-1] + yc[-1, 1:])

    # corners (four corner cases): copy nearest center +/- half steps
    Xc[0, 0]   = xc[0, 0]   - 0.5*(xc[0,1]   - xc[0,0])   - 0.5*(xc[1,0]   - xc[0,0])
    Xc[0, -1]  = xc[0, -1]  + 0.5*(xc[0,-1]  - xc[0,-2])  - 0.5*(xc[1,-1]  - xc[0,-1])
    Xc[-1, 0]  = xc[-1, 0]  - 0.5*(xc[-1,1]  - xc[-1,0])  + 0.5*(xc[-1,0]  - xc[-2,0])
    Xc[-1, -1] = xc[-1, -1] + 0.5*(xc[-1,-1] - xc[-1,-2]) + 0.5*(xc[-1,-1] - xc[-2,-1])

    Yc[0, 0]   = yc[0, 0]   - 0.5*(yc[0,1]   - yc[0,0])   - 0.5*(yc[1,0]   - yc[0,0])
    Yc[0, -1]  = yc[0, -1]  + 0.5*(yc[0,-1]  - yc[0,-2])  - 0.5*(yc[1,-1]  - yc[0,-1])
    Yc[-1, 0]  = yc[-1, 0]  - 0.5*(yc[-1,1]  - yc[-1,0])  + 0.5*(yc[-1,0]  - yc[-2,0])
    Yc[-1, -1] = yc[-1, -1] + 0.5*(yc[-1,-1] - yc[-1,-2]) + 0.5*(yc[-1,-1] - yc[-2,-1])

    return Xc, Yc
