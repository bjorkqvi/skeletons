from __future__ import annotations
from typing import TYPE_CHECKING
import numpy as np
from .skeleton import Skeleton
from .point_skeleton import PointSkeleton
from . import distance_funcs
from .managers.coordinate_manager import CoordinateManager
from .managers.metadata_manager import MetaDataManager

from .variables import Coordinate, DataVar
import geo_parameters as gp
from typing import Optional, Union
from .dask_computations import undask_me
from . import logger
import warnings
from .errors import SkeletonError, MissingDatasetError, ProjectionError
rlon_var = Coordinate(name="x", meta=gp.grid.RLon, coord_group="spatial")
rlat_var = Coordinate(name="y", meta=gp.grid.RLat, coord_group="spatial")
lon_var = Coordinate(name="lon", meta=gp.grid.Lon, coord_group="spatial", rotated_version=rlon_var)
lat_var = Coordinate(name="lat", meta=gp.grid.Lat, coord_group="spatial", rotated_version=rlat_var)
x_var = Coordinate(name="x", meta=gp.grid.X, coord_group="spatial")
y_var = Coordinate(name="y", meta=gp.grid.Y, coord_group="spatial")
rlon_var.unrotated_version = x_var
rlat_var.unrotated_version = y_var

INITIAL_CARTESIAN_COORDS = [y_var, x_var]
INITIAL_SPHERICAL_COORDS = [lat_var, lon_var]
INITIAL_VARS = []

CRSValue = Union[int, str, tuple[int, str], dict]

class GriddedSkeleton(Skeleton):
    """Gives a gridded structure to the Skeleton.

    In practise this means that:

    1) Grid coordinates are defined as x,y / lon,lat.
    2) Methods x(), y() / lon(), lat() will return the vectors defining the grid.
    3) Methods xy() / lonlat() will return a list of all points of the grid
    (i.e. raveled meshgrid).
    """

    meta = MetaDataManager(ds_manager=None)
    core = CoordinateManager(INITIAL_CARTESIAN_COORDS, INITIAL_VARS, metadata_manager=meta)

    @classmethod
    def from_skeleton(
        cls,
        skeleton: Skeleton,
    ) -> GriddedSkeleton:
        """Creates a new GriddedSkeleton containing only points from another GriddedSkeleton.

         No data is transferred"""
        if not skeleton.is_gridded():
            raise TypeError(
                "Can't create a GriddedSkeleton from a non-gridded data structure!"
            )


        lon, lat = skeleton.lon(strict=True), skeleton.lat(strict=True)        
        x, y = skeleton.x(strict=True), skeleton.y(strict=True)

        new_skeleton = cls(lon=lon, lat=lat, x=x, y=y, name=skeleton.name)
        if new_skeleton.core.is_projected():
            new_skeleton.proj.set(skeleton.proj.crs())

        return new_skeleton

    @staticmethod
    def is_gridded() -> bool:
        return True

    @staticmethod
    def _initial_coords(spherical: bool = False) -> list[Coordinate]:
        """Initial coordinates used with GriddedSkeletons. Additional coordinates
        can be added by decorators (e.g. @add_coord, @add_time).
        """
        if spherical:
            return INITIAL_SPHERICAL_COORDS
        else:
            return INITIAL_CARTESIAN_COORDS

    @staticmethod
    def _initial_vars(spherical: bool = False) -> list[DataVar]:
        """Initial coordinates used with GriddedSkeletons. Additional variables
        can be added by decorator @add_datavar.
        """
        return INITIAL_VARS

    def ravel(self, proj: Optional[str] = None, crs: Optional[CRSValue] = None, verbose: Optional[bool]=None) -> "PointSkeleton":
        """
        Convert the skeleton points from a regular structure to a non-regular structure.

        This function processes the skeleton by converting its points from a regular grid 
        structure to a non-regular structure. It also allows you to specify whether the 
        skeleton's native coordinate system should be spherical (`'lonlat'`) or projected/rotated 
        (`'xy'`) using the `proj` argument. Additionally, the function supports transforming the 
        points into a specified coordinate reference system (`crs`), even if the structure is 
        already non-regular.

        Args:
            proj (str, optional): 
                Determines the native coordinate system for the new skeleton:
                - `'lonlat'`: Use a spherical coordinate system (longitude/latitude).
                - `'xy'`: Use a projected or rotated Cartesian coordinate system.
                Defaults to `None`, meaning no change to the current native CRS.

            crs (CRSValue, optional): 
                The target coordinate reference system (CRS) to which the skeleton points 
                should be transformed. If provided, the points are transformed into the specified 
                CRS. Defaults to `None`, meaning no CRS transformation is applied.

            verbose (bool, optional): 
                If `True`, provides detailed output during the process. If `None`, falls back 
                to the global verbosity setting. Defaults to the global verbosity setting.

        Returns:
            PointSkeleton: 
                A new `PointSkeleton` object containing the points after applying the optional 
                native CRS adjustment (`proj`), CRS transformation (`crs`), and conversion to 
                a non-regular structure.

        Example:
            >>> skeleton.ravel(proj="lonlat", verbose=True) # Converts target to sperical lon-lat coordinates
            >>> skeleton.ravel(proj="xy", crs=(33,W))  # Converts the raveled points to UTM 33W coordinates
            >>> skeleton.ravel()  # No changes to CRS
        """
        points = PointSkeleton.from_skeleton(self, proj=proj)
        if crs is not None:
            x, y = points.xy(crs=crs)
            points = PointSkeleton(x=x, y=y, crs=crs)
        return self.resample.grid(points, engine='ravel', verbose=verbose)

    def _determine_slice_inds(self, x_slice, y_slice, xstr:str, ystr:str, crop:str):
        # lon and lat are tuples: lon = (lon0, lon1); lat = (lat0, lat1)

        if x_slice is not None:
            x0, x1, x_step = x_slice.start, x_slice.stop, x_slice.step
        else:
            x0, x1, x_step = None, None, None
        if y_slice is not None:
            y0, y1, y_step = y_slice.start, y_slice.stop, y_slice.step
        else:
            y0, y1, y_step = None, None, None

        # get 2D arrays (y, x)
        if xstr == 'x':
            x_arr = self.xgrid()
            y_arr = self.ygrid()
        else:
            x_arr = self.longrid()
            y_arr = self.latgrid()

        # build pointwise conditions (handles wrap-around separately if needed)
        if x0 is not None:
            x_cond = (x_arr >= x0) & (x_arr < x1)
        else:
            x_cond = np.full(x_arr.shape, True)
        if y0 is not None:
            y_cond = (y_arr >= y0) & (y_arr < y1)
        else:
            y_cond = np.full(y_arr.shape, True)

        
        if crop == 'outer': # Include all point within the x-y slices
            mask_rows = np.any(x_cond & y_cond, axis=1)  # length = ny
            mask_cols = np.any(x_cond & y_cond, axis=0)  # length = nx
        
            ys = np.where(mask_rows)[0]
            xs = np.where(mask_cols)[0]
        elif crop == 'inner': # All returned points are witihin the x-y slies
            mask = x_cond & y_cond
            rect = largest_true_rectangle(mask)
            if rect is None:
                # no True points at all
                ys = xs = np.array([], dtype=int)
            else:
                top, bottom, left, right = rect
                ys = np.arange(top, bottom + 1)
                xs = np.arange(left, right + 1)

        else:
            raise KeyError(f"'crop' needs to be 'outer' of 'inner', not {crop}!")


        if ys.size == 0 or xs.size == 0:
            raise ValueError(f"No data found inside {xstr}={x_slice}, {ystr}={y_slice}")

        x_slice = slice(int(xs.min()), int(xs.max()) + 1, x_step)
        y_slice = slice(int(ys.min()), int(ys.max()) + 1, y_step)

        return x_slice, y_slice
        

    def _sel_from_inverse_search(self, crop, **kwargs):
        """Selects points or slices using the respective indeces
        
        Used if
        
        1) lon-lat is provided for projected skeleton
        2) x-y is provided for spherical skeleton
        
        Any slices are evaluated using the method 'crop' ['outer', 'inner']
        Missing slices are treated as None, and kept trivially
        
        If single points are provided (as values or lists/arrays), a nearest neighbour search is
        conducted using yank_points() and skeleton is cut to those points."""
        if self.core.is_projected(): # Lon-latgiven in a projected grid
            x_str = 'lon'
            y_str = 'lat'
        else:
            x_str = 'x'
            y_str = 'y'

        x, y = kwargs.get(x_str), kwargs.get(y_str)

        x_slice = x if isinstance(x, slice) else None
        y_slice = y if isinstance(y, slice) else None
        x_val = x if not isinstance(x, slice) and x is not None else None
        y_val = y if not isinstance(y, slice) and x is not None else None
        
        if x_slice is not None or y_slice is not None:
            slice_inds_x, slice_inds_y = self._determine_slice_inds(x, y, x_str, y_str, crop=crop)
            return self.isel(**{self.core.x_str:slice_inds_x, self.core.y_str: slice_inds_y})

        if (x_val is not None and y_val is None) or (y_val is not None and x_val is None):
            if self.core.is_projected():
                if x_val is not None:
                    coord_str = 'lon'
                    val = x_val
                else:
                    coord_str = 'lat'
                    val = y_val
                raise SkeletonError(f"Can't select from a projected skeleton by providing only {coord_str} = {val}! Give both coordinates, or a slice.")
            else:                
                if x_val is not None:
                    coord_str = 'x'
                    val = x_val
                else:
                    coord_str = 'y'
                    val = y_val
                raise SkeletonError(f"Can't select from a speherical skeleton by providing only {coord_str} = {val}! Give both coordinates, or a slice.")
        


        if (x_val is not None) and (y_val is not None): 
            inds_dict = self.yank_point(**{self.core.x_str:x_val, self.core.y_str: y_val})
            return self.isel(**{self.core.x_str:inds_dict['inds_x'], self.core.y_str: inds_dict['inds_y']})


        
    def sel(self, crop: str = 'outer', name: Optional[str] = None, **kwargs) -> "Skeleton":
        if crop not in ['inner', 'outer']:
            raise ValueError(f"'crop' needs to be 'outer' or 'inner', not {crop}")

        # Check if we are selecting using lon/lat in cartesian or x/y in spherical. Then we must determine inds
        lon_lat_inverse_search = ('lon' in kwargs.keys() or 'lat' in kwargs.keys()) and self.core.is_projected()
        x_y_inverse_search = ('x' in kwargs.keys() or 'y' in kwargs.keys()) and not self.core.is_projected()

        
        if lon_lat_inverse_search or x_y_inverse_search:
            data = self._sel_from_inverse_search(crop, **kwargs)

            # These will crash sel since inverse search is made on coordinates not in the dataset
            for var in ['x','y','lon','lat']:
                if kwargs.get(var,'NA') != 'NA':
                    del kwargs[var]
        else:
            data = self

        # Select rest using normal sel
        new_data = data.from_ds(
            data.ds().sel(**kwargs),
            data_vars=data.core.non_coord_objects(),
            keep_ds_names=True,
            name=(name or self.name),
        )

        if not new_data.core.is_projected():
            new_data.proj.set_utm(self.proj.utm())
        return new_data
 
    # def _quicklook_quiver(self, ax, arrow_data: np.ndarray, proj:str, var:str, wrt: str, sparse):
    #     """This is called by the quicklook method of the Skelton class"""
    #     if proj is None:
    #         xgrid, ygrid = self.xgrid(native=True), self.ygrid(native=True)
    #     elif proj == 'lonlat':
    #         xgrid, ygrid = self.longrid(), self.latgrid()
    #     elif proj == 'xy':
    #             xgrid, ygrid = self.xgrid(), self.ygrid()
        
        
    #     if sparse:
    #         if isinstance(sparse, bool):
    #             nr_of_points = 25
    #         else:
    #             nr_of_points = sparse
    #         if len(arrow_data.shape) == 1:
    #             step = np.floor(len(arrow_data)/nr_of_points).astype(int)
    #             step = np.maximum(step, 1)
    #             arrow_data = arrow_data[::step]
    #             xgrid = xgrid[::step]
    #             ygrid = ygrid[::step]
    #         else:
    #             xstep = np.floor(arrow_data.shape[1]/nr_of_points).astype(int)
    #             ystep = np.floor(arrow_data.shape[0]/nr_of_points).astype(int)
    #             xstep = np.maximum(xstep, 1)
    #             ystep = np.maximum(ystep, 1)
    #             arrow_data = arrow_data[::ystep, ::xstep]

    #             xgrid = xgrid[::ystep, ::xstep]
    #             ygrid = ygrid[::ystep, ::xstep]

    #     ax.quiver(xgrid, ygrid, np.cos(arrow_data), np.sin(arrow_data), label=f"{var}{wrt}")


    #     return ax
    
    def proj_grid(self, crs, crop: str = 'outer',**kwargs) -> "GriddedSkeleton":
        """Creates a new instance of the class that is based on the projected CRS if the original instance is spherical, and vice versa.
        
        The new grid minimally covers the old grid"""
        def interval_covers(edges, edges2):
            if edges[0] < edges2[0]:
                return False
            if edges[1] > edges2[1]:
                return False
            return True
            
        def create_new_grid(coord_dict, crs,**kwargs):
            new_grid = self.__class__(**coord_dict, crs=crs)
            if kwargs:
                new_grid.set_spacing(**kwargs)
            else:
                new_grid.set_spacing(dmx=self.dmx(), dmy=self.dmy())
            return new_grid

        coord_dict = self.coord_dict()
        if self.core.is_projected():
            x_str, y_str = 'lon', 'lat'
            not_x_str, not_y_str = 'x','y'
            dx, dy = self.dlon(), self.dlat()
        else:
            x_str, y_str = 'x','y'
            not_x_str, not_y_str = 'lon', 'lat'
            dx, dy = self.dx(), self.dy()

        del coord_dict[not_x_str]
        del coord_dict[not_y_str]
        
        if crop == 'inner':
            raise NotImplementedError(f"'crop' = 'inner' not implemented!")
            mean_x = sum(self.edges(x_str, crs=crs))/2
            mean_y = sum(self.edges(y_str, crs=crs))/2
            coord_dict[x_str] = (mean_x-dx, mean_x+dx)
            coord_dict[y_str] = (mean_y-dy, mean_y+dy)


            new_grid = create_new_grid(coord_dict, crs=crs,**kwargs)
        
            x_too_small, y_too_small = True, True
            xstep = 10
            ystep = 10
            if self.dmx() >= self.dmy():
                xstep = 10
                ystep = int(np.round(self.dmx()/self.dmy()))*xstep
            else:
                ystep = 10
                xstep = int(np.round(self.dmy()/self.dmx()))*ystep
            expansions = []
            logger.log.info('Iterating to find a grid fitting inside projected parent grid...')
            while x_too_small or y_too_small:

                x_edge = self.edges(not_x_str)
                x_edge = (x_edge[0] - self.dlon(native=True), x_edge[1] + self.dlon(native=True))

                if x_too_small and not interval_covers(new_grid.edges(not_x_str), x_edge):
                    x_too_small = False
                if y_too_small and (not interval_covers(new_grid.edges(not_y_str), self.edges(not_y_str))):
                    y_too_small = False
                if not y_too_small and not interval_covers(new_grid.edges(not_x_str), self.edges(not_y_str)):
                    x_too_small = False

                if x_too_small:
                    expansions.append('x')
                    coord_dict[x_str] = (coord_dict[x_str][0]-xstep*new_grid.dx(native=True), coord_dict[x_str][1]+xstep*new_grid.dx(native=True))
                        
                if y_too_small:
                    expansions.append('y')
                    coord_dict[y_str] = (coord_dict[y_str][0]-ystep*new_grid.dy(native=True), coord_dict[y_str][1]+ystep*new_grid.dy(native=True))


                new_grid = create_new_grid(coord_dict, crs=crs,**kwargs)

            if 'y' in expansions[-2:]:
                coord_dict[y_str] = (coord_dict[y_str][0]+ystep*new_grid.dy(native=True), coord_dict[y_str][1]-ystep*new_grid.dy(native=True))
            if 'x' in expansions[-2:]:
                coord_dict[x_str] = (coord_dict[x_str][0]+xstep*new_grid.dx(native=True), coord_dict[x_str][1]-xstep*new_grid.dx(native=True))
            new_grid = create_new_grid(coord_dict, crs=crs,**kwargs)

        elif crop == 'outer':
            coord_dict[x_str] = self.edges(x_str, crs=crs)
            coord_dict[y_str] = self.edges(y_str, crs=crs)
            new_grid = create_new_grid(coord_dict, crs=crs,**kwargs)

        else:
            raise ValueError(f"'crop' needs to be 'inner' or 'outer', not {crop}!")

        return new_grid

    def xgrid(
        self, native: bool = False, strict: bool = False, crs=None,chunks=None
    ) -> Union[np.ndarray, None]:
        """Returns a meshgrid of projected x-values.

        For spherical grids, longitude values are returned if `native=True`.

        Args:
            native (bool, optional): If `True`, returns longitude values if the Skeleton 
                is spherical. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is spherical. 
                Defaults to `False`.
        Returns:
            np.ndarray: A meshgrid of projected x-values.
        """
        if not self.core.is_projected() and strict:
            return None
        
        if self.dask.is_active():
            chunks = self.dask.chunks

        if chunks is not None:
            row_len = self.size("spatial")[1]
            target_bytes = 128 * 2**20   # 128 MiB
            itemsize = 8                 # float64

            target_elems = target_bytes // itemsize
            k = max(1, target_elems // row_len)
            chunks = k * row_len

        x, _ = self.xy(native=native, chunks=chunks,crs=crs)
        
        return x.reshape(self.size("spatial"))
    
    def ygrid(
        self, native: bool = False, strict: bool = False, crs=None,chunks = None
    ) -> Union[np.ndarray, None]:
        """Returns a meshgrid of projected y-values. 

        For spherical grids, longitude values are returned if `native=True`.

        Args:
            native (bool, optional): If `True`, returns longitude values if the Skeleton 
                is spherical. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is spherical. 
                Defaults to `False`.
        Returns:
            np.ndarray: A meshgrid of projected y-values.
        """
        if not self.core.is_projected() and strict:
            return None
        if self.dask.is_active():
            chunks = self.dask.chunks

        if chunks is not None:
            row_len = self.size("spatial")[1]
            target_bytes = 128 * 2**20   # 128 MiB
            itemsize = 8                 # float64

            target_elems = target_bytes // itemsize
            k = max(1, target_elems // row_len)
            chunks = k * row_len
        
        _, y = self.xy(native=native, chunks=chunks,crs=crs)
        
        return y.reshape(self.size("spatial"))

    def longrid(self, native: bool = False, strict: bool = False) -> Union[np.ndarray, None]:
        """Returns a meshgrid of longitude values. For an x-y grid without a projection, returns `None`.

        Args:
            native (bool, optional): If `True`, returns projected x-values if the Skeleton 
                is cartesian. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is cartesian. 
                Defaults to `False`.

        Returns:
            np.ndarray: A meshgrid of longitude values.
        """
        if self.core.is_projected() and strict:
            return None
        lon, _ = self.lonlat(native=native)
        if lon is None:  # Might happen if UTM-zone is not set
            return None
        if self.dask.is_active():
            lon = self.dask.dask_me(lon)
        return np.reshape(lon, self.size("spatial"))

    def latgrid(self, native: bool = False, strict: bool = False) -> Union[np.ndarray, None]:
        """Returns a meshgrid of latitudes values. For an x-y grid without a projection, returns `None`.

        Args:
            native (bool, optional): If `True`, returns projected y-values if the Skeleton 
                is cartesian. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is cartesian. 
                Defaults to `False`.

        Returns:
            np.ndarray: A meshgrid of latitude values.
        """
        if self.core.is_projected() and strict:
            return None
        _, lat = self.lonlat(native=native)

        if lat is None:  # Might happen if UTM-zone is not set
            return None
        if self.dask.is_active():
            lat = self.dask.dask_me(lat)
        return np.reshape(lat, self.size("spatial"))

    def x(
        self,
        native: bool = False,
        strict: bool = False, 
        crs: Optional[Union[int, str, dict]] = None,
        **kwargs,
    ) -> Union[np.ndarray, None]:
        """Returns the x-coordinate. Return None for spherical grids.

        Args:
            native (bool, optional): If `True`, returns longitude values if the Skeleton 
                is spherical. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is spherical. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the x-coordinate. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            np.ndarray: The x-coordinate values.
        """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")

        if self.ds() is None:
            raise MissingDatasetError

        if not self.core.is_projected():
            if native:
                return self.lon(**kwargs)
            elif strict:
                return None
            elif self.nx() == 1 and self.ny()==1:
                x,_ = self.proj._xy(
                    lon=self.lon(**kwargs),
                    lat=self.lat(**kwargs),
                    crs=crs,
                )

                return x
            return None
        
        use_native_projection = (not hasattr(self, 'proj')) or (crs is None) or (self.proj.crs() == crs) or self.proj.is_engineering() or self.proj.crs() == self.proj.to_crs(crs)
        if  use_native_projection:
            x = self._ds_manager.get("x", **kwargs).data.copy()
        else:
            return None

        return x

    def y(
        self,
        native: bool = False,
        strict: bool = False,
        crs: Optional[Union[int, str, dict]] = None,
        **kwargs,
    ) -> Union[np.ndarray, None]:
        """Returns the y-coordinate. Return None for spherical grids.

        Args:
            native (bool, optional): If `True`, returns latitude values if the Skeleton 
                is spherical. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is spherical. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the y-coordinate. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            np.ndarray: The y-coordinate values.
        """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")

        if self.ds() is None:
            raise MissingDatasetError

        if not self.core.is_projected():
            if native:
                return self.lat(**kwargs)
            elif strict:
                return None
            elif self.nx() == 1 and self.ny()==1:
                _, y = self.proj._xy(
                    lon=self.lon(**kwargs),
                    lat=self.lat(**kwargs),
                    crs=crs,
                )
                return y
            return None

        use_native_projection = (not hasattr(self, 'proj')) or (crs is None) or (self.proj.crs() == crs) or self.proj.is_engineering() or self.proj.crs() == self.proj.to_crs(crs)
        if  use_native_projection:
            y = self._ds_manager.get("y", **kwargs).data.copy()
        else:
            return None

        return y
    
    def lon(
        self,
        native: bool = False,
        strict: bool = False,
        crs: Optional[Union[int, str, dict]] = None,
        **kwargs,
    ) -> Union[np.ndarray, None]:
        """Returns the spherical longitude coordinate. Returns None for x-y grids.

        Args:
            native (bool, optional): If `True`, returns UTM x-values if the Skeleton 
                is cartesian. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is cartesian. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the longitude. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            np.ndarray: The longitude values.
        """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")

        if self.ds() is None:
            raise MissingDatasetError

        if self.core.is_projected():
            if native:
                return self.x(crs=crs, **kwargs)
            elif strict:
                return None
            elif self.nx() == 1 and self.ny()==1:
                lon, _ = self.proj._lonlat(
                    x=self.x(**kwargs) ,
                    y=self.y(**kwargs) ,
                    crs=crs,
                )
                return lon
            return None
        if crs is not None:
            warnings.warn(f"Ignoring CRS={crs}, since requesting lon from a lon-lat skeleton...")
        return self._ds_manager.get("lon", **kwargs).data.copy()

    def lat(
        self,
        native: bool = False,
        strict: bool = False,
        crs: Optional[Union[int, str, dict]] = None,
        **kwargs,
    ) -> Union[np.ndarray, None]:
        """Returns the spherical latitude coordinate. Returns None for x-y grids.

        Args:
            native (bool, optional): If `True`, returns UTM x-values if the Skeleton 
                is cartesian. Defaults to `False`.
            strict (bool, optional): If `True`, returns `None` if the Skeleton is cartesian. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the longitude. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            np.ndarray: The latitude values.
        """

        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")

        if self.ds() is None:
            raise MissingDatasetError

        if self.core.is_projected():
            if native:
                return self.y(crs=crs, **kwargs)
            elif strict:
                return None
            elif self.nx() == 1 and self.ny()==1:
                _, lat =  self.proj._lonlat(
                    x=self.x(**kwargs) ,
                    y=self.y(**kwargs) ,
                    crs=crs,
                )
                return lat
            return None
        if crs is not None:
            warnings.warn(f"Ignoring CRS={crs}, since requesting lat from a lon-lat skeleton...")
        return self._ds_manager.get("lat", **kwargs).data.copy()

    def xy(
        self,
        native: bool = False,
        strict: bool = False,
        crs: Optional[Union[int, str, dict]] = None,
        chunks = None,
        **kwargs,
    ) -> tuple[np.ndarray, np.ndarray]:
        """Returns a tuple of x- and y-coordinates for all points.

        Args:
            native (bool, optional): If `True`, returns longitude and latitude values if the Skeleton 
                is spherical. Defaults to `False`.
            strict (bool, optional): If `True`, returns `(None, None)` if the Skeleton is spherical. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the coordinates. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            tuple[np.ndarray, np.ndarray]: A tuple of x- and y-coordinates.
        """

        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        if not self.core.is_projected() and strict:
            return None, None

        x, y = self._native_xy(**kwargs)


        if self.core.is_projected() or (not self.core.is_projected() and native):
            use_native_projection = (crs is None) or (self.proj.crs() == crs) or self.proj.is_engineering() or self.proj.crs() == self.proj.to_crs(crs)
            if use_native_projection:
                return x, y
        
        if self.core.is_projected():
            crs = crs or self.proj.crs()
            lon, lat = self.proj._lonlat(
                x=x,
                y=y,
                crs=crs,
            )
        else:
            crs = crs or self.proj.utm()
            lon, lat = x, y

        x, y = self.proj._xy(lon=lon,
            lat=lat,
            crs=crs,
            chunks=chunks
        )
        return x, y
    
    def lonlat(
        self,
        native: bool = False,
        strict: bool = False,
        crs: Optional[Union[int, str, dict]] = None,
        **kwargs,
    ) -> tuple[np.ndarray, np.ndarray]:
        """Returns a tuple of longitude and latitude for all points. Returns None for x-y grids with no projecteion.

        Args:
            native (bool, optional): If `True`, returns projected x- and y-values if the Skeleton 
                is cartesian. Defaults to `False`.
            strict (bool, optional): If `True`, returns `(None, None)` if the Skeleton is cartesian. 
                Defaults to `False`.
            crs (Optional[Union[int, str, dict]], optional): Specifies the CRS to use for retrieving 
                the coordinates. Defaults to the current grid CRS.
            **kwargs: Additional arguments passed to internal methods.

        Returns:
            tuple[np.ndarray, np.ndarray]: A tuple of longitude and latitude values.
        """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        

        if self.core.is_projected() and strict:
            return None, None
        
        x, y = self._native_xy(**kwargs)

        if not self.core.is_projected():
            if crs is not None:
                warnings.warn(f"Ignoring CRS={crs}, since requesting lon-lat from a lon-lat skeleton...")
            return x, y

        if self.core.is_projected() and native and crs is None:
            return x, y
            

        crs = crs or self.proj.crs()
        lon, lat = self.proj._lonlat(
            x=x,
            y=y,
            crs=crs,
        )


        return lon, lat


    def _native_xy(
        self, **kwargs
    ) -> tuple[np.ndarray, np.ndarray]:
        """Returns a tuple of native x and y of all points."""

        x, y = np.meshgrid(
            self.x(native=True, **kwargs),
            self.y(native=True, **kwargs),
        )

        return x.ravel(), y.ravel()

    def set_spacing(
        self,
        dlon: float = 0.0,
        dlat: float = 0.0,
        dx: float = 0.0,
        dy: float = 0.0,
        dmx: float = 0.0,
        dmy: float = 0.0,
        dm: float = 0.0,
        dnmi: float = 0.0,
        nx: int = 0,
        ny: int = 0,
        floating_edge: bool = False,
    ) -> None:
        """Defines longitude and latitude vectors based on desired spacing.

        Options (priority in this order)
        nx, ny [grid points]:   Grid resolution is set to have nx points in
                                longitude and ny points in latitude direction.

        dlon, dlat [deg]:       Grid spacing is set as close to the given resolution
                                as possible (edges are fixed).

        dm [m]:                 Grid spacing is set close to dm metres.

        dnmi [nmi]:            Grid spacing is set close to dnmi nautical miles.

        dx, dy [m]:             Grid spacing is set as close as dx and dy metres as
                                possible.

        Set floating_edge=True to force exact dlon, dlat
        and instead possibly move lon_max, lat_max slightly
        to make it work (only compatibel with native coordinates).

        """
        
        if dm:
            dmx, dmy = dm, dm

        if any([nx, dx, dmx, dlon, dnmi]):
            nx, native_x_end = distance_funcs.determine_nx(self,"x", nx, dx, dmx, dlon, dnmi, floating_edge)
        else:
            nx, native_x_end = len(self.x(native=True)), self.edges('x', native=True)[-1]
        if any([ny, dy, dmy, dlat, dnmi]):
            ny, native_y_end = distance_funcs.determine_nx(self,"y", ny, dy, dmy, dlat, dnmi, floating_edge)
        else:
            ny, native_y_end = len(self.y(native=True)), self.edges('y', native=True)[-1]

        # Unique to not get [0,0,0] etc. arrays if nx=1
        x_native = np.unique(np.linspace(self.x(native=True)[0], native_x_end, nx))
        y_native = np.unique(np.linspace(self.y(native=True)[0], native_y_end, ny))

        if self.core.is_projected():
            x = x_native
            y = y_native
            lon = None
            lat = None
        else:
            lon = x_native
            lat = y_native
            x = None
            y = None

        old_metadata = self.meta._metadata
        self._init_structure(x, y, lon, lat)
        self.meta.set_by_dict(old_metadata)
    
    def dmx(self,native: bool = False, strict: bool = False) -> float:
        """The grid distance in metres for the x-direction.
        
        For cartesian grids this method is identical to .dx()
        For grids with non cartesian projectsion (e.g. rotated pole), .dx() will give """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        
        if (not self.core.is_projected() or self.core.is_rotated()) and strict and (not native):
            return None
        if self.nx() == 1:
            return 0.0

        if self.core.is_cartesian():
            x = self.edges('x')
            
            return float((x[1]-x[0])/(self.nx()-1))
        else:
            if native:
                if self.core.is_projected():
                    return self.dx()
                else:
                    return self.dlon()
            midpoint = np.floor(self.ny()/2).astype(int)
            data_slice = self.isel(**{self.core.y_str:midpoint}).ravel()
            data_slice.proj.reset_utm()
            return data_slice.dmx()


    def dmy(self,native: bool = False, strict: bool = False) -> float:
        """The grid distance in metres for the y-direction.
        
        For cartesian grids this method is identical to .dy()
        For grids with non cartesian projectsion (e.g. rotated pole), .dy() will give """
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")

        if (not self.core.is_projected() or self.core.is_rotated()) and strict and (not native):
            return None
        
        if self.ny() == 1:
            return 0.0

        if self.core.is_cartesian():
            y = self.edges('y')
            return float((y[1]-y[0])/(self.ny()-1))

        if native:
            if self.core.is_projected():
                return self.dy()
            else:
                return self.dlat()
            
        midpoint = np.floor(self.nx()/2).astype(int)
        data_slice = self.isel(**{self.core.x_str:midpoint}).ravel()
        data_slice.proj.reset_utm()
        return data_slice.dmy()

    def dy(self, native: bool = False, strict: bool = False) -> float:
        """Mean grid spacing of the y vector. Conversion made for spherical grids."""
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        
        if not self.core.is_projected():
            if native:
                return self.dlat()
            if strict:
                return None
            return self.dmy()
        
        if self.ny() == 1:
            return 0.0
      
        if self.proj.units_are_in_degrees():
            # Spherical grid with rotated pole (units in degrees, not meter)
            midpoint = np.floor(self.nx()/2).astype(int)
            data_slice = self.isel(x=midpoint)
            
            rlat = data_slice.edges('y')
            return float((rlat[1]-rlat[0])/(self.ny()-1))

        # Spherical grid with cartesian (e.g. UTM) projection
        return self.dmy(native=native, strict=strict)


    def dx(self, native: bool = False, strict: bool = False) -> float:
        """Mean grid spacing of the x vector. Conversion made for spherical grids."""
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        
        if not self.core.is_projected():
            if native:
                return self.dlon()
            if strict:
                return None
            return self.dmx()
            
        if self.nx() == 1:
            return 0.0

        if self.proj.units_are_in_degrees():
            # Spherical grid with rotated pole (units in degrees, not meter)
            midpoint = np.floor(self.ny()/2).astype(int)
            data_slice = self.isel(y=midpoint)
            rlon = data_slice.edges('x')
            return float((rlon[1]-rlon[0])/(self.nx()-1))

        # Spherical grid with cartesian (e.g. UTM) projection
        return self.dmx(native=native, strict=strict)


    def dlat(self, native: bool = False, strict: bool = False):
        """Mean grid spacing of the latitude vector. Conversion made for
        cartesian grids."""
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        if not self.core.is_projected():
            if self.ny() == 1:
                return 0.0
            lat = self.edges('lat')
            return float((lat[1]-lat[0])/(self.ny()-1))

        if native:
            return self.dy()
        if strict:
            return None
        
        if self.proj.is_engineering():  # Cartesian grid with no set projection
            return None

        if self.ny() == 1:
            return 0.0

        # Take a slice at the midpoint of the x dimension to estimate the mean grid spacing in longitude
        midpoint = np.floor(self.nx()/2).astype(int)
        data_slice = self.isel(x=midpoint)
        lon, lat = data_slice.lonlat()
        lon, lat = np.median(lon), np.median(lat)

        if not self.proj.units_are_in_degrees():
            dy = self.dmy()
        else:
            dy = data_slice.dmy()

        return distance_funcs.dy_to_dlat(dy=dy, lat=lat, lon=lon)


    def dlon(self, native: bool = False, strict: bool = False):
        """Mean grid spacing of the latitude vector. Conversion made for
        cartesian grids."""
        if native and strict:
            raise ValueError("Can't set both 'native' and 'strict' to True!")
        
        
        if not self.core.is_projected():
            if self.nx() == 1:
                return 0.0
            lon = self.edges('lon')
            return float((lon[1]-lon[0])/(self.nx()-1))

        if native:
            return self.dx()
        if strict:
            return None
        
        if self.proj.is_engineering():  # Cartesian grid with no set projection
            return None

        if self.nx() == 1:
            return 0.0

        # Take a slice at the midpoint of the y dimension to estimate the mean grid spacing in longitude
        midpoint = np.floor(self.ny()/2).astype(int)
        data_slice = self.isel(y=midpoint)
        lon, lat = data_slice.lonlat()
        lon, lat = np.median(lon), np.median(lat)

        if not self.proj.units_are_in_degrees():
            dx = self.dmx()
        else:
            dx = data_slice.dmx()

        return distance_funcs.dx_to_dlon(dx=dx, lat=lat, lon=lon)


    def _check_mask_right_shape(
        self, mask: np.ndarray, coord: str, **kwargs
    ) -> np.array:
        """Checks that the given mask is same shape as the skeleton.
        Creates a full True maks if mask is None"""
        if mask is None:
            return np.full(self.size("spatial", **kwargs), True)

        mask = np.array(mask)

        if mask.shape != self.size("spatial", **kwargs) and mask.shape != self.shape(
            coord
        ):
            raise ValueError(
                f"Skeleton has shape {self.size('spatial',**kwargs)} and {coord} has shape {self.shape(coord)} but mask is shape {mask.shape}"
            )
        return mask




def largest_true_rectangle(mask: np.ndarray):
    """
    Find the largest axis-aligned rectangle consisting only of True in a 2D boolean array.

    Parameters
    ----------
    mask : np.ndarray
        2D boolean array of shape (ny, nx).

    Returns
    -------
    top, bottom, left, right : int
        Indices of the maximal rectangle:
        - rows: top .. bottom (inclusive)
        - cols: left .. right (inclusive)

        If no True values are present, returns None.
    
    Provided by ChatGTP-5.1 through Sikt AI
    """
    if mask.ndim != 2:
        raise ValueError("mask must be a 2D array")

    ny, nx = mask.shape

    # heights[j] = number of consecutive True cells in column j up to current row
    heights = np.zeros(nx, dtype=int)

    best_area = 0
    best_rect = None  # (top, bottom, left, right)

    for i in range(ny):  # for each row
        # Update heights
        # If mask[i, j] is True, increment height; else reset to 0
        heights = np.where(mask[i], heights + 1, 0)

        # Now find largest rectangle in this histogram (heights)
        # Classic monotonic stack algorithm
        stack = []  # will store column indices with increasing heights
        # We append a zero height sentinel to flush the stack at the end
        for j in range(nx + 1):
            curr_height = heights[j] if j < nx else 0

            # Maintain increasing stack
            while stack and curr_height < heights[stack[-1]]:
                h = heights[stack.pop()]
                # width = distance to current index or to previous smaller height
                left_index = stack[-1] + 1 if stack else 0
                right_index = j - 1
                width = right_index - left_index + 1

                area = h * width
                if area > best_area:
                    best_area = area
                    # h extends up from row i: height h means rows i - h + 1 .. i
                    bottom = i
                    top = i - h + 1
                    left = left_index
                    right = right_index
                    best_rect = (top, bottom, left, right)

            stack.append(j)

    return best_rect