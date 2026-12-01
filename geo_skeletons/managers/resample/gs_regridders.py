
from .xr_regridders import xr_regridders
from .scipy_regridders import scipy_regridders
from ... import logger 

def gs_regridder(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Default regridder. Defaults to xarray in most cases, but since xarray can't handle regridded point data with any other method 
    than 'nearest', these cases the call is redirected to 'scipy'
    
    In the future could automatically use other more efficient methods if they are installed."""

    if data.is_gridded():
        if new_data.is_gridded():
            func = xr_regridders.get('gridded_to_gridded')
        else:
            func = xr_regridders.get('gridded_to_point')
    else:
        if new_data.is_gridded():
            if method == 'nearest':
                func = xr_regridders.get('point_to gridded')
            else:
                func = scipy_regridders.get('point_to_gridded')
        else:
            if method == 'nearest':
                func = xr_regridders.get('point_to point')
            else:
                func = scipy_regridders.get('point_to_point')
    if logger.is_verbose(verbose):
        logger.log.info(f"Continuing with regridder {func}...")
    return func(data, new_grid, new_data, verbose, method, drop_nan, mask_nan, **kwargs)


gs_regridders = {'gridded_to_gridded': gs_regridder,
                 'gridded_to_point': gs_regridder,
                 'point_to_point': gs_regridder, 
                 'point_to_gridded': gs_regridder, 
                 'available': True, 
                 'installation': 'Native (default)', 
                 'options': 'drop_nan: bool, mask_nan: float'}